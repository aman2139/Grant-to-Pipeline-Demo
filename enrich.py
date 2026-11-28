"""Enrich the top N matched accounts using the Claude API with web search.

For each account, asks Claude to research the district and return strict JSON:
{safety_contact, vendor_mentions, incidents, rfps, sources[], confidence}.
Outputs with no sources are rejected outright; confidence < 0.6 goes to the
review queue. Cost and latency are logged per account.
"""
import csv
import json
import os
import time
from pathlib import Path

import anthropic
from dotenv import load_dotenv

load_dotenv()

DATA_DIR = Path(__file__).parent / "data"
MATCHES_CSV = DATA_DIR / "matches.csv"
GRANTEES_CSV = DATA_DIR / "grantees.csv"
ENRICHED_CSV = DATA_DIR / "enriched.csv"
REVIEW_QUEUE_CSV = DATA_DIR / "review_queue.csv"
ENRICHMENT_LOG_CSV = DATA_DIR / "enrichment_log.csv"

MODEL = os.environ.get("ENRICH_MODEL", "claude-sonnet-5-5")
TOP_N = int(os.environ.get("ENRICH_TOP_N", "15"))
CONFIDENCE_THRESHOLD = 0.6

# Rough per-unit cost estimates for logging only (USD); override via env if pricing changes.
PRICE_INPUT_PER_MTOK = float(os.environ.get("PRICE_INPUT_PER_MTOK", "3.0"))
PRICE_OUTPUT_PER_MTOK = float(os.environ.get("PRICE_OUTPUT_PER_MTOK", "15.0"))
PRICE_PER_WEB_SEARCH = float(os.environ.get("PRICE_PER_WEB_SEARCH", "0.01"))

SCHEMA_INSTRUCTIONS = """You are researching a K-12 school district or local government \
entity that received a federal School Violence Prevention Program (SVPP) grant, to support \
a sales outreach team selling school-safety technology (emergency management, video \
surveillance, access control). Use web search to find current, verifiable information.

Return ONLY a single JSON object (no prose, no markdown fences) with exactly these keys:
{
  "safety_contact": "name/title of a safety director, superintendent, or relevant contact if findable, else null",
  "vendor_mentions": ["list of school-safety/security vendor names mentioned in any source, e.g. existing camera/access-control/emergency-notification vendors"],
  "incidents": ["list of brief descriptions of relevant safety incidents, if any, with year if known"],
  "rfps": ["list of open or recent RFPs/procurement notices related to school safety, if any"],
  "sources": ["list of URLs actually used to produce this answer"],
  "confidence": 0.0 to 1.0, your confidence that the above is accurate and well-sourced
}

If you cannot find credible sources, set "sources" to an empty list and "confidence" to 0.0 \
rather than guessing. Every non-null, non-empty field must be traceable to one of the sources."""


def load_accounts() -> list[dict]:
    path = MATCHES_CSV if MATCHES_CSV.exists() else GRANTEES_CSV
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    rows.sort(key=lambda r: int(r["award_amount"]), reverse=True)
    return rows[:TOP_N]


def enrich_account(client: anthropic.Anthropic, account: dict) -> tuple[dict, dict]:
    query = (
        f"Recipient: {account.get('matched_district_name') or account['recipient']}, "
        f"{account['state']}. SVPP award amount: ${int(account['award_amount']):,}."
    )
    start = time.perf_counter()
    resp = client.messages.create(
        model=MODEL,
        max_tokens=2000,
        system=SCHEMA_INSTRUCTIONS,
        tools=[{"type": "web_search_20250305", "name": "web_search", "max_uses": 5}],
        messages=[{"role": "user", "content": query}],
    )
    latency_s = time.perf_counter() - start

    text_blocks = [b.text for b in resp.content if getattr(b, "type", None) == "text"]
    raw_text = "\n".join(text_blocks).strip()

    try:
        start_idx, end_idx = raw_text.index("{"), raw_text.rindex("}") + 1
        parsed = json.loads(raw_text[start_idx:end_idx])
    except (ValueError, json.JSONDecodeError):
        parsed = {"safety_contact": None, "vendor_mentions": [], "incidents": [],
                  "rfps": [], "sources": [], "confidence": 0.0}

    if not parsed.get("sources"):
        parsed["confidence"] = 0.0

    usage = resp.usage
    web_searches = getattr(getattr(usage, "server_tool_use", None), "web_search_requests", 0) or 0
    cost = (
        usage.input_tokens / 1_000_000 * PRICE_INPUT_PER_MTOK
        + usage.output_tokens / 1_000_000 * PRICE_OUTPUT_PER_MTOK
        + web_searches * PRICE_PER_WEB_SEARCH
    )
    log = {
        "recipient": account["recipient"],
        "state": account["state"],
        "latency_s": round(latency_s, 2),
        "input_tokens": usage.input_tokens,
        "output_tokens": usage.output_tokens,
        "web_searches": web_searches,
        "cost_usd": round(cost, 4),
    }
    return parsed, log


def main() -> None:
    accounts = load_accounts()
    client = anthropic.Anthropic()

    enriched_rows, log_rows, review_rows = [], [], []
    total_cost = 0.0

    for account in accounts:
        parsed, log = enrich_account(client, account)
        log_rows.append(log)
        total_cost += log["cost_usd"]
        print(f"{account['recipient']} ({account['state']}): "
              f"confidence={parsed.get('confidence')} latency={log['latency_s']}s cost=${log['cost_usd']}")

        row = {
            **account,
            "safety_contact": parsed.get("safety_contact"),
            "vendor_mentions": "; ".join(parsed.get("vendor_mentions") or []),
            "incidents": "; ".join(parsed.get("incidents") or []),
            "rfps": "; ".join(parsed.get("rfps") or []),
            "sources": "; ".join(parsed.get("sources") or []),
            "confidence": parsed.get("confidence", 0.0),
        }
        enriched_rows.append(row)
        if row["confidence"] < CONFIDENCE_THRESHOLD:
            review_rows.append({**account, "reason": "low enrichment confidence",
                                 "best_score": row["confidence"]})

    DATA_DIR.mkdir(exist_ok=True)
    if enriched_rows:
        with open(ENRICHED_CSV, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(enriched_rows[0].keys()))
            writer.writeheader()
            writer.writerows(enriched_rows)
    if log_rows:
        with open(ENRICHMENT_LOG_CSV, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(log_rows[0].keys()))
            writer.writeheader()
            writer.writerows(log_rows)
    if review_rows:
        file_exists = REVIEW_QUEUE_CSV.exists()
        with open(REVIEW_QUEUE_CSV, "a", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(review_rows[0].keys()))
            if not file_exists:
                writer.writeheader()
            writer.writerows(review_rows)

    print(f"\nEnriched {len(enriched_rows)} accounts, {len(review_rows)} flagged to review queue")
    print(f"Total cost: ${total_cost:.4f}, avg latency: "
          f"{sum(l['latency_s'] for l in log_rows) / len(log_rows):.2f}s")


if __name__ == "__main__":
    main()
