"""Build a checked publish list and checksums without moving or truncating raw AWS evidence."""
from hashlib import file_digest
from pathlib import Path
import argparse
import json
import os
import re
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
DEPLOYMENT = ROOT / "results/aws-deployment/20261204T224450Z"
OUTPUT = ROOT / "output/pdf"
HEAVY = ("swipe_metrics_", "postgres-payloads.csv", "accepted-payloads.csv", "postgres-totals.csv")
RAW_SERIES = {"db-host.jsonl","ingest1-host.jsonl","ingest2-host.jsonl","processing-host.jsonl",
              "consumer.log","postgres.jsonl","rabbit-docker.log","load-client-resources.jsonl"}
PDFS = ("CS6650_Assignment_3_AWS.pdf", "A3_AWS_Performance_Report.pdf", "A3_Local_Performance_Appendix.pdf")
ARTIFACT_SUFFIX = {".json",".jsonl",".md",".png",".log",".txt",".py",".sh",".sql",".java",".csv",".zip",".sha256"}


def hash_file(path):
    with path.open("rb") as stream:
        return file_digest(stream,"sha256").hexdigest()


def is_publishable(path):
    if path.name.startswith(".") or "__pycache__" in path.parts:
        return False
    if path.suffix not in ARTIFACT_SUFFIX:
        return False
    if path.name in RAW_SERIES or path.name == "route-start.json":
        return False
    small_integration = path.is_relative_to(DEPLOYMENT) or path.is_relative_to(HERE / "alb-validation")
    if path.name.startswith(HEAVY) and not small_integration:
        return False
    if "cloudwatch-originals" in path.parts:
        return False
    return path.stat().st_size < 8 * 2**20


def scan_secret(path, secret):
    if path.suffix in {".png", ".zip", ".pdf"}:
        return
    content = path.read_bytes()
    if secret:
        assert secret not in content, f"Broker secret in {path.relative_to(ROOT)}"
    assert not re.search(rb"(?m)^-----BEGIN [A-Z ]*PRIVATE KEY-----\r?$", content), (
        f"Private key block in {path.relative_to(ROOT)}"
    )
    assert not re.search(rb"(?<![A-Z0-9])(?:AKIA|ASIA)[A-Z0-9]{16}(?![A-Z0-9])", content), (
        f"AWS credential-like token in {path.relative_to(ROOT)}"
    )


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish-list", type=Path, required=True, help="File written outside the git worktree")
    args=parser.parse_args()
    excluded = {"raw-evidence-manifest.json"}
    private = os.environ.get("A3_BROKER_PASSWORD_FILE")
    secret = Path(private).read_bytes().strip() if private else None
    raw=[]
    selected=[]
    for base in (HERE, DEPLOYMENT):
        for path in sorted(base.rglob("*")):
            if not path.is_file() or path.name in excluded or "__pycache__" in path.parts:
                continue
            path.relative_to(ROOT)
            if is_publishable(path):
                scan_secret(path,secret)
                selected.append(path)
            else:
                raw.append({"file":path.relative_to(ROOT).as_posix(),"bytes":path.stat().st_size,
                            "sha256":hash_file(path)})
    manifest=HERE/"raw-evidence-manifest.json"
    manifest.write_text(json.dumps({"policy":"Raw evidence retained locally. Listed row exports and high-volume time series were omitted from GitHub.",
                                   "files":raw},indent=2)+"\n")
    selected.extend((manifest,ROOT/"monitoring/guarded_client.py",ROOT/"README.md",ROOT/"AI_USAGE.md"))
    selected.extend(OUTPUT/name for name in PDFS)
    for file in selected:
        assert file.is_file(), file
    listing="\n".join(path.relative_to(ROOT).as_posix() for path in selected)+"\n"
    args.publish_list.write_text(listing)
    print(f"Selected {len(selected)} files ({sum(p.stat().st_size for p in selected)/2**20:.1f} MiB), retained {len(raw)} other files locally.")


if __name__ == "__main__":
    main()
