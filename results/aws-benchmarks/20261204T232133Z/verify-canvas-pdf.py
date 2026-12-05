"""Verify the combined report's sections, merged evidence and external links."""
import argparse
from hashlib import sha256
from pathlib import Path
import subprocess
from urllib.parse import unquote, urlsplit

from pypdf import PdfReader

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
REPORT = ROOT / "output/pdf/CS6650_Assignment_3_AWS.pdf"
DESIGN = ROOT / "output/pdf/A3_Database_Design.pdf"
GITHUB = "/LinCai-prog/CS6650-Assignment3"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--planned-files", type=Path)
    parser.add_argument("--revision", default="HEAD")
    args = parser.parse_args()
    tracked = set(subprocess.check_output(["git","-C",str(ROOT),"ls-tree","-r","--name-only",args.revision],
                                          text=True).splitlines())
    if args.planned_files:
        tracked.update(args.planned_files.read_text().splitlines())
    report = PdfReader(REPORT)
    assert len(PdfReader(DESIGN).pages) == 2
    for i,page in enumerate(PdfReader(DESIGN).pages,1):
        assert report.pages[i].extract_text() == page.extract_text()
    text = [page.extract_text() for page in report.pages]
    assert text[0].count("Completed and verified on AWS") == 3
    assert "AWS performance evaluation" in text[3]
    assert all("No additional cloud experiment is required" not in page for page in text)
    appendix = next(i for i,page in enumerate(text,1) if "Appendix A · Local performance evaluation" in " ".join(page.split()) and i > 3)
    assert any("Batch size and timer comparison" in x for x in text[appendix-1:])
    assert any("CloudWatch CPU credits and instance health" in x for x in text[:appendix-1])
    assert any("AWS active-skier query scalability" in x for x in text[:appendix-1])
    assert sum("Actual HTTP 200 response excerpt from the AWS Java load client" in x for x in text[:appendix-1]) >= 3
    assert not any(len(page.strip()) < 35 for page in text), "Unexpected almost-blank page"
    entries = report.attachments["AWS_Grader_Evidence.zip"]
    assert len(entries) == 1 and sha256(entries[0]).digest() == sha256((HERE/"AWS_Grader_Evidence.zip").read_bytes()).digest()
    links = {}
    for page_no,page in enumerate(report.pages,1):
        for ref in page.get("/Annots",()):
            action = ref.get_object().get("/A")
            url = action.get("/URI") if action else None
            if not url:
                continue
            parsed = urlsplit(url)
            assert parsed.scheme == "https", (page_no,url)
            if parsed.netloc == "github.com" and parsed.path.startswith(GITHUB+"/"):
                repository_tail = parsed.path.removeprefix(GITHUB+"/")
                route, branch, item = repository_tail.split("/",2)
                assert branch == "main", (page_no,url)
                path = unquote(item)
                if route == "blob":
                    assert path in tracked, (page_no,path)
                elif route == "tree":
                    assert any(name.startswith(path+"/") for name in tracked), (page_no,path)
                else:
                    raise AssertionError((page_no,route,path))
            links.setdefault(url,[]).append(page_no)
    assert "https://github.com"+GITHUB in links
    for url,pages in links.items():
        print(", ".join(map(str,pages)),url)
    print(f"PASS verified {len(text)} Canvas pages, appendix starting on page {appendix}, {len(links)} links and matching evidence attachment.")


if __name__=="__main__":
    main()
