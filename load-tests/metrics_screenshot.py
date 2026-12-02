"""Capture a local screenshot of an actual LoadClient Metrics API response."""

import argparse
import html
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory


def create(run, chrome):
    log = (run / "client.log").read_text()
    response = next(line for line in log.splitlines() if line.startswith("PERSISTED_METRICS HTTP "))
    match = re.fullmatch(r"(PERSISTED_METRICS HTTP 200) (\{.*\})", response)
    raw = json.loads(match[2])
    assert raw == json.loads((run / "persisted_metrics_full.json").read_text())
    rows = ["startTime", "endTime", "bucket", "resortId", "dayId", "limit", "skierStats", "resortLeaderboard",
            "visitedResorts", "activeSkierCount", "swipeRate", "persistedSwipes", "topSkiers", "topResorts",
            "skierParticipation"]
    excerpt = {}
    for key in rows:
        value = raw[key]
        excerpt[key] = value[0] if isinstance(value, list) and value else value
    excerpt["skierStats"] = {**raw["skierStats"], "perResortDay": raw["skierStats"]["perResortDay"][:1]}
    # Display one row from each result array. The original, complete log and JSON remain next to it.
    document = """<!DOCTYPE html><html lang="en"><meta charset="utf-8"><title>Metrics API client log</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#f0f4f8;color:#183045;font:17px system-ui;padding:32px}
header{font-size:30px;font-weight:700;margin-bottom:8px}.meta{color:#476175;margin-bottom:20px;font-size:14px}
pre{background:#fff;border:1px solid #bfcfdc;border-radius:12px;padding:17px;margin:0;
font:16px/1.30 ui-monospace,Menlo,monospace;white-space:pre-wrap;}
.status{color:#116650;background:#d9efe6;padding:11px 15px;border-radius:8px;margin-bottom:16px;
font:700 19px ui-monospace,Menlo,monospace}.grid{columns:2;column-gap:26px}.grid>div{break-inside:avoid}
footer{color:#476175;font-size:14px;margin-top:15px}</style>
<header>SkiTrak Metrics API</header><div class="meta">""" + html.escape(run.name) + """ from the Java load client</div>
<div class="status">""" + html.escape(match[1]) + """</div><div class="grid">"""
    for key in rows:
        value = json.dumps(excerpt[key], ensure_ascii=False, separators=(", ", ": "))
        document += f"<div><pre>{html.escape(key + ' = ' + value)}</pre></div>"
    document += """</div><footer>One representative row appears for each result array. Full client.log
 and persisted_metrics_full.json accompany this screenshot.</footer></html>"""
    html_file = run / "metrics-api-log.html"
    html_file.write_text(document)
    with TemporaryDirectory(prefix="a3-metrics-chrome-") as profile:
        result = subprocess.run([str(chrome), "--headless", "--disable-background-networking", "--disable-gpu",
              "--disable-sync", "--no-first-run", "--host-resolver-rules=MAP * ~NOTFOUND",
              f"--user-data-dir={profile}", "--window-size=1230,905",
              f"--screenshot={run / 'metrics-api-log.png'}", html_file.resolve().as_uri()],
              capture_output=True, text=True, timeout=40)
    (run / "metrics-screenshot-render.log").write_text(result.stdout + result.stderr)
    result.check_returncode()
    if not (run / "metrics-api-log.png").is_file():
        raise RuntimeError("Chromium did not write the screenshot")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--chrome", type=Path, required=True)
    args = parser.parse_args()
    create(args.run.resolve(), args.chrome)


if __name__ == "__main__":
    main()
