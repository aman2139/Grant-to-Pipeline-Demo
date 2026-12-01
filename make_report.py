"""Turn a recorded demo run into a self-contained, shareable results page.

    python3 make_report.py data/runs/sample_run.jsonl report.html
"""
import json
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import demo_engine as eng  # noqa: E402

def main() -> None:
    src, out = Path(sys.argv[1]), Path(sys.argv[2])
    events = [json.loads(l) for l in src.read_text().splitlines() if l.strip()]

    stages = {e["stage"]: e["summary"] for e in events if e["type"] == "stage" and e["status"] == "done"}
    done = next(e for e in events if e["type"] == "done")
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
    }
    tpl = (Path(__file__).parent / "static" / "report_template.html").read_text()
    out.write_text(tpl.replace("__DATA__", json.dumps(data).replace("</", "<\\/")))
    print(f"wrote {out} ({out.stat().st_size // 1024} KB), {len(accounts)} accounts")


if __name__ == "__main__":
    main()
