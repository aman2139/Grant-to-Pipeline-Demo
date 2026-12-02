"""Turn a recorded demo run into a self-contained, shareable results page.

    python3 make_report.py data/runs/sample_run.jsonl report.html [--fragment]

--fragment omits the <html>/<head> wrapper (for hosts that add their own).
"""
import json
import sys
from datetime import datetime
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import demo_engine as eng  # noqa: E402

def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit("usage: python make_report.py <run file .jsonl> <output .html> [--fragment]")
    src, out = Path(sys.argv[1]), Path(sys.argv[2])
    if not src.exists():
        raise SystemExit(f"{src} not found. Saved runs are in data/runs/ and data/runs/archive/")
    events = [json.loads(l) for l in src.read_text().splitlines() if l.strip()]

    stages = {e["stage"]: e["summary"] for e in events if e["type"] == "stage" and e["status"] == "done"}
    done = next((e for e in events if e["type"] == "done"), None)
    if done is None:
        raise SystemExit(f"{src} is an unfinished run (it has no results). Pick a finished run, "
                         f"e.g. data/runs/last_run.jsonl or a file in data/runs/archive/")
    run = next((e for e in events if e["type"] == "run"), {})
    matches = [r for e in events if e["type"] == "matches" for r in e["rows"]]
    claude_calls = [m for m in matches if m["method"] in ("claude", "claude_reject")]
    review = [m for m in matches if m["method"] == "review"]
    trail = defaultdict(list)
    for e in events:
        if e["type"] == "research_activity" and e.get("kind") == "search":
            trail[e["id"]].append(e["text"])
    warnings = [e["msg"] for e in events if e["type"] == "log" and e.get("level") == "warn"]

    accounts = done["accounts"]
    for a in accounts:
        a["queries"] = trail.get(a["id"], [])

    data = {
        "summary": done["summary"],
        "stages": stages,
        "models": run.get("models", {}),
        "claude": claude_calls,
        "review": review,
        "accounts": accounts,
        "companies_csv": eng.to_csv([eng.company_row(a) for a in accounts], eng.COMPANY_COLUMNS),
        "contacts_csv": eng.to_csv([c for a in accounts for c in eng.contact_rows(a)], eng.CONTACT_COLUMNS),
        "warnings": warnings,
        # the recording file is written when the run finishes, so its mtime is the run date
        "run_date": "{0:%b} {0.day}, {0.year}".format(datetime.fromtimestamp(src.stat().st_mtime)),
    }
    tpl = (Path(__file__).parent / "static" / "report_template.html").read_text()
    page = tpl.replace("__DATA__", json.dumps(data).replace("</", "<\\/"))
    if "--fragment" not in sys.argv:   # default: a full document you can double-click open
        page = ('<!doctype html>\n<html lang="en"><head><meta charset="utf-8">'
                '<meta name="viewport" content="width=device-width, initial-scale=1">'
                '</head><body style="margin:0">\n' + page + "\n</body></html>\n")
    out.write_text(page)
    print(f"wrote {out} ({out.stat().st_size // 1024} KB), {len(accounts)} accounts")


if __name__ == "__main__":
    main()
