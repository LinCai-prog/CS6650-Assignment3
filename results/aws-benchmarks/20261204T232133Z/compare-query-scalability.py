"""Compare the measured AWS PostgreSQL active-skier windows and saved plans."""
from datetime import datetime
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
CASES = (("baseline-retry","500K baseline"),("stress-retry-2","1M stress"),
         ("stress-retry","1M stress"),("endurance","Endurance"))


def read(path):
    return json.loads(path.read_text())


def tree(node):
    yield node
    for child in node.get("Plans",()):
        yield from tree(child)


def scope(queries, summary, name, window, matched):
    plan = read(queries / (name+"-plan.json"))[0]
    raw = (queries / (name+".log")).read_text()
    distinct = [int(line) for line in raw.splitlines() if line.isdecimal()]
    assert distinct and len(set(distinct)) == 1, distinct
    root = plan["Plan"]
    scans = [node for node in tree(root) if node.get("Relation Name") == "swipe_events"]
    assert scans, f"Missing swipe_events scan in {name}"
    scan_types = [f"{node['Node Type']} {node.get('Index Name','')}".strip() for node in scans]
    scan_rows = sum(node["Actual Rows"]*node["Actual Loops"] for node in scans)
    return {
        "matchingRows":matched if matched is not None else scan_rows,
        "matchingRowsSource":"Full-window Metrics API persistedSwipes" if matched is not None else "Actual scan output rows × loops",
        "distinctSkiers":distinct[0], "windowSeconds":window, "timing":summary["sql"][name],
        "plan": {"scanTypes":scan_types,"scanActualRowSum":scan_rows,"executionMs":plan["Execution Time"],
                 "planningMs":plan["Planning Time"],"rootNode":root["Node Type"],
                 "sharedHitBlocks":root["Shared Hit Blocks"],"sharedReadBlocks":root["Shared Read Blocks"],
                 "tempReadBlocks":root["Temp Read Blocks"],"tempWrittenBlocks":root["Temp Written Blocks"],
                 "sortNodes":[node["Node Type"] for node in tree(root) if "Sort" in node["Node Type"]],
                 "scanEstimate":[node["Plan Rows"] for node in scans],
                 "evidence":(queries / (name+"-plan.json")).relative_to(HERE).as_posix()},
    }


def main():
    cases={}
    observed = set()
    for directory,label in CASES:
        if label in observed:
            continue
        runtime=HERE/directory
        summary_path=runtime/"queries/summary.json"
        if not summary_path.is_file():
            continue
        q=read(summary_path)
        result=read(runtime/"result.json")
        if result["status"]!="PASS" or not all(name in q["sql"] for name in ("active_skiers_60s","active_skiers_full")):
            continue
        metrics=sorted((runtime/"queries").glob("metrics-*.json"))
        numbers={read(file)["persistedSwipes"] for file in metrics}
        expected=result["verification"]["persisted"]
        assert not numbers or numbers=={expected}
        elapsed=(datetime.fromisoformat(q["end"])-datetime.fromisoformat(q["start"])).total_seconds()
        cases[directory]={"label":label,"persistedWorkload":expected,"database":q["database"],
                         "full":scope(runtime/"queries",q,"active_skiers_full",elapsed,next(iter(numbers),None)),
                         "narrow":scope(runtime/"queries",q,"active_skiers_60s",60,None)}
        observed.add(label)
    (HERE/"query-scalability.json").write_text(json.dumps(cases,indent=2)+"\n")
    lines=["# AWS active-skier query scalability",
           "",
           "All cases use the same SQL function, read-only post-drain psql measurement, warmup call, seven full-window timings, "
           "and a separate EXPLAIN (ANALYZE, BUFFERS) of the equivalent exact DISTINCT query. The full window follows the case's "
           "first-send and last-response boundaries and includes its warmup. The narrow comparison uses the final 60 seconds.",
           "",
           "| AWS case / window | Matching swipes | p50 / p95 / p99 ms | Plan exec ms | Shared hit / read blocks | Temp read / write blocks |",
           "| --- | --- | --- | --- | --- | --- |"]
    for row in cases.values():
        for window,text in (("full","full"),("narrow","60 s")):
            m=row[window]
            t=m["timing"]
            p=m["plan"]
            lines.append(f"| {row['label']} {text} | {m['matchingRows']:,} | "
                         f"{t['p50Ms']:.2f} / {t['p95Ms']:.2f} / {t['p99Ms']:.2f} | {p['executionMs']:.2f} | "
                         f"{p['sharedHitBlocks']:,} / {p['sharedReadBlocks']:,} | {p['tempReadBlocks']:,} / {p['tempWrittenBlocks']:,} |")
    lines += ["","| AWS case / window | Leaf plan | Saved execution plan |","| --- | --- | --- |"]
    for row in cases.values():
        for window,text in (("full","full"),("narrow","60 s")):
            p=row[window]["plan"]
            lines.append(f"| {row['label']} {text} | {', '.join(p['scanTypes'])} | [Plan]({p['evidence']}) |")
    lines += ["",
        "The full-window matching count comes from Metrics for the same time bounds where available. "
        "The narrow-window counts use the actual scan output. Buffer fields are PostgreSQL block counts. The saved EXPLAIN execution is its own observation.",
        "",
        "The full-window rows have different durations, counts, and cache and plan conditions. Each AWS case also ran on the same database "
        "with earlier days retained, and the three trials ran at different times in a fixed order. This comparison measures the specific "
        "windows and plan choices. It does not isolate physical relation size or establish a general scaling curve.",
    ]
    (HERE/"QUERY_SCALABILITY.md").write_text("\n".join(lines)+"\n")
    print(f"Recorded AWS full and narrow active-skier comparisons in {len(cases)} cases")


if __name__=="__main__":
    main()
