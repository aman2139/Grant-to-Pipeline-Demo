"""Enrich the top N matched accounts via llm.py: grounded web research, then
structured extraction.

Accounts: top ENRICH_TOP_N by award size, enrollment as tie-breaker.

Per account:
  1. llm.research()      -- search-grounded findings + grounding source URLs
  2. llm.generate_json() -- extract {safety_contact, vendor_mentions, incidents,
                             rfps, sources[], confidence} from those findings only

`sources` is restricted to URLs the search grounding actually returned (model-
invented URLs are dropped). No grounded sources -> confidence forced to 0.
Confidence < 0.6, or a failed call, goes to the review queue. Cost and latency
are logged per account. Aborts after MAX_CONSECUTIVE_FAILURES failures in a row
(e.g. search grounding not enabled on the API project).
"""
import csv
import os
import time
from pathlib import Path

from dotenv import load_dotenv
from pydantic import BaseModel, Field

import llm

load_dotenv()

DATA_DIR = Path(__file__).parent / "data"
MATCHES_CSV = DATA_DIR / "matches.csv"
GRANTEES_CSV = DATA_DIR / "grantees.csv"
DISTRICTS_CSV = DATA_DIR / "districts.csv"
ENRICHED_CSV = DATA_DIR / "enriched.csv"
REVIEW_QUEUE_CSV = DATA_DIR / "review_queue.csv"
ENRICHMENT_LOG_CSV = DATA_DIR / "enrichment_log.csv"

RESEARCH_MODEL = os.environ.get("ENRICH_RESEARCH_MODEL") or None  # None -> LLM_MODEL_SMART
EXTRACT_MODEL = os.environ.get("ENRICH_EXTRACT_MODEL") or None    # None -> LLM_MODEL_FAST
TOP_N = int(os.environ.get("ENRICH_TOP_N", "15"))
CONFIDENCE_THRESHOLD = 0.6
MAX_CONSECUTIVE_FAILURES = int(os.environ.get("ENRICH_MAX_CONSECUTIVE_FAILURES", "3"))
ENRICH_REASONS = ("low enrichment confidence", "enrichment failed")

# Cost estimates for logging only (USD). Token defaults are 0 (Gemini free tier);
# search default approximates paid-tier grounding past the monthly free allowance.
# Override via env when pricing/tier differs.
PRICE_INPUT_PER_MTOK = float(os.environ.get("PRICE_INPUT_PER_MTOK", "0"))
PRICE_OUTPUT_PER_MTOK = float(os.environ.get("PRICE_OUTPUT_PER_MTOK", "0"))
PRICE_PER_WEB_SEARCH = float(os.environ.get("PRICE_PER_WEB_SEARCH", "0.014"))

RESEARCH_INSTRUCTIONS = """You are researching a K-12 school district or local government \
entity that received a federal School Violence Prevention Program (SVPP) grant, to support \
a sales outreach team selling school-safety technology (emergency management, video \
surveillance, access control). Search the web for current, verifiable information on:
- the district's safety/security director, superintendent, or other relevant contact (name + title)
- school-safety/security vendors it already uses (cameras, access control, emergency notification, visitor management)
- notable school-safety incidents (with year)
- open or recent RFPs / procurement notices related to school safety or security
Report only what sources support; say explicitly when something could not be found."""

EXTRACT_INSTRUCTIONS = """Extract structured fields from the research notes below. Use ONLY \
facts stated in the notes; never add outside knowledge.
- safety_contact: "Name, Title" of a safety director/superintendent/relevant contact, or null
- vendor_mentions: school-safety/security vendor names mentioned
- incidents: brief descriptions of relevant safety incidents, with year if known
- rfps: open or recent school-safety/security RFPs or procurement notices
- sources: URLs from the numbered source list that support the fields above
- confidence: 0.0-1.0, how well-sourced and specific to THIS entity the fields are \
(0.0 if the notes are about a different entity or found nothing)."""


class Enrichment(BaseModel):
    safety_contact: str | None = None
    vendor_mentions: list[str] = Field(default_factory=list)
    incidents: list[str] = Field(default_factory=list)
    rfps: list[str] = Field(default_factory=list)
    sources: list[str] = Field(default_factory=list)
    confidence: float = 0.0


def load_enrollment() -> dict[str, int]:
    if not DISTRICTS_CSV.exists():
        return {}
    with open(DISTRICTS_CSV, newline="") as f:
        return {r["leaid"]: int(float(r["enrollment"])) for r in csv.DictReader(f)
                if r.get("enrollment") and float(r["enrollment"]) > 0}


def load_accounts() -> list[dict]:
    """Top N by award size; enrollment breaks ties (dozens of awards sit at the
    $500k cap, so award alone would just pick file order)."""
    path = MATCHES_CSV if MATCHES_CSV.exists() else GRANTEES_CSV
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    enrollment = load_enrollment()
    rows.sort(key=lambda r: (int(r["award_amount"]), enrollment.get(r.get("matched_leaid", ""), 0)),
              reverse=True)
    return rows[:TOP_N]


def enrich_account(account: dict) -> Enrichment:
    entity = account.get("matched_district_name") or account["recipient"]
    query = (
        f"{RESEARCH_INSTRUCTIONS}\n\nEntity: {entity}, {account['state']} "
        f"(grant recipient listed as \"{account['recipient']}\"; "
        f"SVPP award ${int(account['award_amount']):,})."
    )
    findings = llm.research(query, model=RESEARCH_MODEL)
    grounded = findings["sources"]
    if not grounded:
        return Enrichment()

    sources_block = "\n".join(f"{i+1}. {u}" for i, u in enumerate(grounded))
    prompt = (
        f"{EXTRACT_INSTRUCTIONS}\n\nEntity: {entity}, {account['state']}\n\n"
        f"Research notes:\n{findings['text']}\n\nSources:\n{sources_block}"
    )
    result = llm.generate_json(prompt, Enrichment, model=EXTRACT_MODEL)
    cited = [u for u in result.sources if u in grounded]
    result.sources = cited or grounded
    result.confidence = min(max(result.confidence, 0.0), 1.0)
    return result


def cost_log(account: dict, calls: list[dict], latency_s: float, error: str) -> dict:
    live = [c for c in calls if not c["cache_hit"]]
    in_tok = sum(c["input_tokens"] for c in live)
    out_tok = sum(c["output_tokens"] for c in live)
    searches = sum(1 for c in live if c["kind"] == "research")
    cost = (in_tok / 1e6 * PRICE_INPUT_PER_MTOK + out_tok / 1e6 * PRICE_OUTPUT_PER_MTOK
            + searches * PRICE_PER_WEB_SEARCH)
    return {
        "recipient": account["recipient"],
        "state": account["state"],
        "latency_s": round(latency_s, 2),
        "input_tokens": in_tok,
        "output_tokens": out_tok,
        "web_searches": searches,
        "cache_hits": len(calls) - len(live),
        "cost_usd": round(cost, 4),
        "error": error,
    }


def write_csv(path: Path, rows: list[dict]) -> None:
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def update_review_queue(new_rows: list[dict]) -> None:
    """Replace prior enrichment entries (keeps match.py's entries) so re-runs don't
    duplicate, and write under the existing header instead of appending
    mismatched columns."""
    existing, fieldnames = [], ["state", "recipient", "award_amount", "reason", "best_score"]
    if REVIEW_QUEUE_CSV.exists():
        with open(REVIEW_QUEUE_CSV, newline="") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames or fieldnames
            existing = [r for r in reader if not r.get("reason", "").startswith(ENRICH_REASONS)]
    rows = existing + new_rows
    if not rows:
        return
    with open(REVIEW_QUEUE_CSV, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    accounts = load_accounts()
    enriched_rows, log_rows, review_rows = [], [], []
    consecutive_failures = 0

    for account in accounts:
        error = ""
        start = time.perf_counter()
        with llm.track() as calls:
            try:
                result = enrich_account(account)
                consecutive_failures = 0
            except Exception as exc:  # noqa: BLE001 -- log, flag for review, keep going
                error = f"{type(exc).__name__}: {str(exc)[:200]}"
                result = Enrichment()
                consecutive_failures += 1
        log = cost_log(account, calls, time.perf_counter() - start, error)
        log_rows.append(log)
        print(f"{account['recipient']} ({account['state']}): confidence={result.confidence} "
              f"sources={len(result.sources)} latency={log['latency_s']}s cost=${log['cost_usd']}"
              + (f" ERROR {error}" if error else ""))

        enriched_rows.append({
            **account,
            "safety_contact": result.safety_contact or "",
            "vendor_mentions": "; ".join(result.vendor_mentions),
            "incidents": "; ".join(result.incidents),
            "rfps": "; ".join(result.rfps),
            "sources": "; ".join(result.sources),
            "confidence": result.confidence,
        })
        if error:
            review_rows.append({**account, "reason": f"enrichment failed: {error[:80]}",
                                 "best_score": ""})
        elif result.confidence < CONFIDENCE_THRESHOLD:
            review_rows.append({**account, "reason": "low enrichment confidence",
                                 "best_score": result.confidence})

        if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
            print(f"\nAborting: {consecutive_failures} consecutive failures. Last error: {error}\n"
                  "If this is 429 RESOURCE_EXHAUSTED on research(), Google Search grounding "
                  "likely isn't enabled for this API project (requires billing).")
            break

    DATA_DIR.mkdir(exist_ok=True)
    if log_rows:
        write_csv(ENRICHMENT_LOG_CSV, log_rows)
    failed = sum(1 for log in log_rows if log["error"])
    if consecutive_failures >= MAX_CONSECUTIVE_FAILURES and failed == len(log_rows):
        raise SystemExit(f"No account enriched; {ENRICHED_CSV} left unchanged. "
                         f"See {ENRICHMENT_LOG_CSV}.")
    write_csv(ENRICHED_CSV, enriched_rows)
    update_review_queue(review_rows)

    print(f"\nEnriched {len(enriched_rows) - failed}/{len(enriched_rows)} accounts "
          f"({failed} failed), {len(review_rows)} flagged to review queue")
    print(f"Total est. cost: ${sum(l['cost_usd'] for l in log_rows):.4f}, avg latency: "
          f"{sum(l['latency_s'] for l in log_rows) / len(log_rows):.2f}s")


if __name__ == "__main__":
    main()
