"""Live, event-streaming version of the grant-to-pipeline run, for demos.

One `Run` executes every stage in a background thread and appends JSON events
to an in-memory log that the web server (demo_server.py) streams to browsers
over SSE. Stages:

    ingest     DOJ SVPP award list -> 211 grantee rows (parse_awards.py)
    reference  NCES district directory for the grantee states (nces.py)
    match      entity resolution: rapidfuzz on core names, Claude adjudicates ties
    research   Claude + live web search on the top-N accounts, strict-schema output
    score      timing / fit / intent rubric, product wedge, routing
    draft      Claude writes a first-touch email per account (streamed)
    export     HubSpot-ready companies.csv / contacts.csv

Every live run is recorded to data/runs/last_run.jsonl so it can be replayed
event-for-event (mode="replay") when there's no network or key on stage.
"""
from __future__ import annotations

import csv
import io
import json
import os
import re
import shutil
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse

from dotenv import load_dotenv

import match

load_dotenv()

DATA_DIR = Path(__file__).parent / "data"
GRANTEES_CSV = DATA_DIR / "grantees.csv"
DISTRICTS_CSV = DATA_DIR / "districts.csv"
PARTNERS_CSV = DATA_DIR / "partners.csv"
RUNS_DIR = DATA_DIR / "runs"
LAST_RUN = RUNS_DIR / "last_run.jsonl"
SAMPLE_RUN = RUNS_DIR / "sample_run.jsonl"   # committed fallback recording
ARCHIVE_DIR = RUNS_DIR / "archive"           # one file per complete live run
WORKED_RESET = RUNS_DIR / "worked_reset.json"  # "Start fresh": runs before this time don't count

RESEARCH_MODEL = os.environ.get("ENRICH_MODEL", "claude-sonnet-5-5")
DRAFT_MODEL = os.environ.get("DRAFT_MODEL", "claude-sonnet-5-5")
ADJUDICATION_MODEL = match.ADJUDICATION_MODEL
RESEARCH_WORKERS = int(os.environ.get("RESEARCH_WORKERS", "3"))
MAX_SEARCHES = int(os.environ.get("RESEARCH_MAX_SEARCHES", "8"))
MAX_PAGE_READS = int(os.environ.get("RESEARCH_MAX_PAGE_READS", "4"))
AE_ENROLLMENT_THRESHOLD = 5000
SENDER_COMPANY = os.environ.get("DEMO_SENDER_COMPANY", "our team")

# USD per million tokens / per search, for the on-screen cost meter only.
PRICES = {
    "claude-sonnet-5-5": (2.0, 10.0),
    "claude-haiku-5-5": (0.10, 0.50),
    "claude-opus-5-5": (4.0, 20.0),
}
PRICE_PER_SEARCH = 0.01

FALLBACK_BETA = "server-side-fallback-2026-07-01"
UPDATES_BETA = "thinking-display-updates-2026-08-18"

STATE_ABBR = {
    "Alabama": "AL", "Alaska": "AK", "Arizona": "AZ", "Arkansas": "AR", "California": "CA",
    "Colorado": "CO", "Connecticut": "CT", "Delaware": "DE", "Florida": "FL", "Georgia": "GA",
    "Hawaii": "HI", "Idaho": "ID", "Illinois": "IL", "Indiana": "IN", "Iowa": "IA",
    "Kansas": "KS", "Kentucky": "KY", "Louisiana": "LA", "Maine": "ME", "Maryland": "MD",
    "Massachusetts": "MA", "Michigan": "MI", "Minnesota": "MN", "Mississippi": "MS",
    "Missouri": "MO", "Montana": "MT", "Nebraska": "NE", "Nevada": "NV", "New Hampshire": "NH",
    "New Jersey": "NJ", "New Mexico": "NM", "New York": "NY", "North Carolina": "NC",
    "North Dakota": "ND", "Ohio": "OH", "Oklahoma": "OK", "Oregon": "OR", "Pennsylvania": "PA",
    "Rhode Island": "RI", "South Carolina": "SC", "South Dakota": "SD", "Tennessee": "TN",
    "Texas": "TX", "Utah": "UT", "Vermont": "VT", "Virginia": "VA", "Washington": "WA",
    "West Virginia": "WV", "Wisconsin": "WI", "Wyoming": "WY", "District of Columbia": "DC",
}

WEDGES = {
    "Emergency Mgmt": "a unified emergency communication, panic alert and reunification platform",
    "Video": "modern, AI-assisted video security coverage",
    "Access": "campus-wide access control and visitor management",
}
CATEGORY_TO_WEDGE = {
    "emergency_comms": "Emergency Mgmt", "panic_alert": "Emergency Mgmt",
    "video": "Video", "access_control": "Access", "visitor_mgmt": "Access",
}

# --------------------------------------------------------------------------- research schema

PROFILE_TOOL = {
    "name": "save_account_profile",
    "description": (
        "Save the finished research profile for this account. Call exactly once, after "
        "your web research is done. Only include facts you found in a source."
    ),
    "strict": True,
    "input_schema": {
        "type": "object",
        "additionalProperties": False,
        "required": ["website_domain", "entity_type", "city", "summary", "contacts",
                     "safety_stack", "incidents", "procurement", "grant_use_plan",
                     "staff_email_examples", "general_contact", "sources", "confidence"],
        "properties": {
            "website_domain": {"type": ["string", "null"],
                               "description": "Official website domain, e.g. bisbeeschools.org"},
            "entity_type": {"type": "string", "enum": [
                "K-12 school district", "Charter / independent school", "Tribal / BIE school",
                "City or county government", "Law enforcement agency", "Other"]},
            "city": {"type": ["string", "null"]},
            "summary": {"type": "string",
                        "description": "Two sentences a sales rep can read in 10 seconds."},
            "contacts": {
                "type": "array",
                "description": "Up to 3 people who would own a school-safety purchase "
                               "(superintendent, safety/security director, facilities, IT, chief).",
                "items": {
                    "type": "object", "additionalProperties": False,
                    "required": ["name", "title", "email", "phone", "source_url"],
                    "properties": {
                        "name": {"type": "string"},
                        "title": {"type": "string"},
                        "email": {"type": ["string", "null"],
                                  "description": "Only if printed on a page you read; never constructed."},
                        "phone": {"type": ["string", "null"],
                                  "description": "Direct or office line as printed, else null."},
                        "source_url": {"type": "string"},
                    },
                },
            },
            "general_contact": {
                "type": "object", "additionalProperties": False,
                "description": "The district's general or main-office contact as printed on its site "
                               "(e.g. info@, communications@, superintendent's office inbox, front desk).",
                "required": ["email", "phone", "source_url"],
                "properties": {
                    "email": {"type": ["string", "null"]},
                    "phone": {"type": ["string", "null"]},
                    "source_url": {"type": ["string", "null"]},
                },
            },
            "staff_email_examples": {
                "type": "array",
                "description": "Up to 6 other staff name/email pairs printed on the district's own "
                               "site (any role). Used only to learn the email format.",
                "items": {
                    "type": "object", "additionalProperties": False,
                    "required": ["name", "email"],
                    "properties": {"name": {"type": "string"}, "email": {"type": "string"}},
                },
            },
            "safety_stack": {
                "type": "array",
                "description": "Security products/vendors the account already uses.",
                "items": {
                    "type": "object", "additionalProperties": False,
                    "required": ["vendor", "category", "evidence"],
                    "properties": {
                        "vendor": {"type": "string"},
                        "category": {"type": "string", "enum": [
                            "video", "access_control", "visitor_mgmt", "emergency_comms",
                            "panic_alert", "weapons_detection", "other"]},
                        "evidence": {"type": "string"},
                    },
                },
            },
            "incidents": {
                "type": "array",
                "items": {
                    "type": "object", "additionalProperties": False,
                    "required": ["summary", "date", "source_url"],
                    "properties": {
                        "summary": {"type": "string"},
                        "date": {"type": ["string", "null"]},
                        "source_url": {"type": "string"},
                    },
                },
            },
            "procurement": {
                "type": "array",
                "description": "Open or recent RFPs, bids, board-approved purchases, bond/levy "
                               "measures touching safety or security.",
                "items": {
                    "type": "object", "additionalProperties": False,
                    "required": ["title", "status", "date", "source_url"],
                    "properties": {
                        "title": {"type": "string"},
                        "status": {"type": "string", "enum": ["open", "awarded", "planned", "passed", "unknown"]},
                        "date": {"type": ["string", "null"]},
                        "source_url": {"type": "string"},
                    },
                },
            },
            "grant_use_plan": {"type": ["string", "null"],
                               "description": "What the account said it will spend the SVPP "
                                              "award on, if published (press release, board minutes)."},
            "sources": {"type": "array", "items": {"type": "string"}},
            "confidence": {"type": "number",
                           "description": "0.0-1.0: how well-sourced this profile is overall."},
        },
    },
}

RESEARCH_SYSTEM = """You are a B2B sales researcher preparing account intelligence for a \
team that sells school-safety technology (emergency communication and panic alerts, video \
security, access control and visitor management).

The account just won a 2025 DOJ COPS School Violence Prevention Program (SVPP) award. SVPP \
funds coordination with law enforcement, training, and physical security technology such as \
metal detectors, locks, lighting, emergency notification and other deterrent measures.

The award itself is already confirmed: do not spend searches looking for the DOJ award list.

You have a limited number of web searches and page reads, so spend them in this order:
1. Contacts (most important). Search for the district's own site and its administration, \
staff directory, departments or "contact us" page, then read that page with web_fetch. Public \
districts usually print the superintendent's and department heads' names, work emails and \
phone numbers there. Copy them exactly as printed. Note a few other staff name/email pairs \
from the same site so the email format can be learned, and record the district's general \
contact (main office or info inbox and phone).
2. Who owns safety purchases: superintendent, director of safety/security, facilities, IT, \
chief of police, plus any safety coordinator named on the district site.
3. Current security systems and buying signals: board agendas/minutes, bids, bonds or levies \
that name camera, access control, panic button or visitor management vendors.
4. How they plan to use the SVPP money (district announcements, board minutes, local news).
5. Notable recent safety incidents, only if reported by credible news.

Do not repeat near-identical queries; if a search finds nothing, change approach (for example \
search the district's own domain). Never invent a person, \
email, vendor or URL: every item must come from a page you actually saw, and leave a field \
empty or null rather than guess. When done, call save_account_profile exactly once."""

DRAFT_SYSTEM = """You write first-touch sales emails for a school-safety technology company. \
Voice: a credible peer, plain language, no hype, no exclamation marks, no buzzwords \
("synergy", "game-changer", "leverage", "revolutionize"). 90-130 words in the body. \
Reference ONE specific, true fact from the research, tie it to the SVPP award, offer one \
concrete next step. Output format, nothing else:
Subject: <subject line, under 8 words>

<email body, signed "[Your name]">"""


# --------------------------------------------------------------------------- helpers

def _cost(model: str, usage) -> float:
    pin, pout = PRICES.get(model, (2.0, 10.0))
    searches = getattr(getattr(usage, "server_tool_use", None), "web_search_requests", 0) or 0
    cache_read = getattr(usage, "cache_read_input_tokens", 0) or 0
    cache_write = getattr(usage, "cache_creation_input_tokens", 0) or 0
    return ((usage.input_tokens + cache_write * 1.25 + cache_read * 0.1) / 1e6 * pin
            + usage.output_tokens / 1e6 * pout + searches * PRICE_PER_SEARCH)


def _domain(url: str) -> str:
    try:
        return urlparse(url).netloc.removeprefix("www.")
    except ValueError:
        return url


def _to_int(v) -> int | None:
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def load_partners() -> dict[str, dict]:
    if not PARTNERS_CSV.exists():
        return {}
    with open(PARTNERS_CSV, newline="") as f:
        return {row["state"]: row for row in csv.DictReader(f)}


# Cloud sessions reserve ANTHROPIC_API_KEY for the agent itself, so a key saved under
# that name never reaches the process. DEMO_ANTHROPIC_API_KEY works everywhere.
KEY_ENV_NAMES = ("ANTHROPIC_API_KEY", "DEMO_ANTHROPIC_API_KEY")


def _clean_key(raw: str | None) -> str:
    return (raw or "").strip().strip("'\"")


def _usable_key(key: str) -> bool:
    """HTTP headers can't carry spaces or characters like the '…' of a truncated copy."""
    return bool(key) and key.isascii() and not any(ch.isspace() for ch in key)


def api_key() -> str | None:
    key = next((_clean_key(os.environ[n]) for n in KEY_ENV_NAMES if _clean_key(os.environ.get(n))), "")
    return key if _usable_key(key) else None


def api_key_malformed() -> bool:
    """A key is set but can't be used as-is (usually copied shortened, with '…')."""
    return any(_clean_key(os.environ.get(n)) for n in KEY_ENV_NAMES) and api_key() is None


def requests_errors() -> tuple:
    import requests
    return (requests.ConnectionError, requests.Timeout)


def has_apollo_key() -> bool:
    """True only for a usable key, so the toolbar never says Apollo is connected when it isn't."""
    return _usable_key(_clean_key(os.environ.get("APOLLO_API_KEY")))


def has_api_key() -> bool:
    return bool(api_key() or os.environ.get("ANTHROPIC_AUTH_TOKEN"))


def replay_source() -> Path | None:
    for p in (LAST_RUN, SAMPLE_RUN):
        if p.exists() and p.stat().st_size > 0:
            return p
    return None


# --------------------------------------------------------------------------- saved runs

_ARCHIVE_ID = re.compile(r"^a-(\d{4}-\d{2}-\d{2}_\d{6})$")
_runs_cache: dict[str, tuple[float, dict | None]] = {}


def run_path(run_id: str) -> Path | None:
    """Map a public run id to a file. Only these three shapes exist, so an id can
    never point outside data/runs."""
    if run_id == "last":
        return LAST_RUN if LAST_RUN.exists() else None
    if run_id == "sample":
        return SAMPLE_RUN if SAMPLE_RUN.exists() else None
    m = _ARCHIVE_ID.match(run_id)
    if m:
        p = ARCHIVE_DIR / f"run_{m.group(1)}.jsonl"
        return p if p.exists() else None
    return None


def read_run(path: Path) -> dict | None:
    """The run's final `done` event plus its start event, or None for an unfinished file."""
    key = str(path)
    mtime = path.stat().st_mtime
    cached = _runs_cache.get(key)
    if cached and cached[0] == mtime:
        return cached[1]
    start, done = None, None
    with open(path) as f:
        for line in f:
            if '"type": "run"' in line[:80] and start is None:
                start = json.loads(line)
            elif '"type": "done"' in line[:80]:
                done = json.loads(line)
    result = None
    if done:
        result = {"start": start or {}, "done": done}
    _runs_cache[key] = (mtime, result)
    return result


def list_runs() -> list[dict]:
    """Every finished saved run, newest first. Duplicate files (last_run is a copy of the
    newest archive; the committed sample may be one too) are shown once."""
    import hashlib
    candidates: list[tuple[str, Path, str]] = []
    if ARCHIVE_DIR.exists():
        for p in sorted(ARCHIVE_DIR.glob("run_*.jsonl"), reverse=True):
            rid = "a-" + p.stem.removeprefix("run_")
            if _ARCHIVE_ID.match(rid):
                candidates.append((rid, p, "archive"))
    for rid, p, kind in (("last", LAST_RUN, "last"), ("sample", SAMPLE_RUN, "sample")):
        if p.exists():
            candidates.append((rid, p, kind))
    seen: dict[str, dict] = {}
    out = []
    for rid, p, kind in candidates:
        digest = hashlib.md5(p.read_bytes()).hexdigest()
        if digest in seen:
            if kind == "sample":
                seen[digest]["committed"] = True
            continue
        run = read_run(p)
        if not run:
            continue
        done, start = run["done"], run["start"]
        accounts = done.get("accounts") or []
        people = [c for a in accounts for c in ((a.get("profile") or {}).get("contacts") or [])]
        summary = done.get("summary") or {}
        when = start.get("started_at")
        if not when and kind == "archive":
            when = time.mktime(time.strptime(p.stem.removeprefix("run_"), "%Y-%m-%d_%H%M%S"))
        entry = {
            "id": rid, "kind": kind, "committed": kind == "sample",
            "finished_at": when,
            "file": str(p.relative_to(DATA_DIR.parent)) if p.is_relative_to(DATA_DIR.parent) else p.name,
            "accounts": len(accounts), "contacts": len(people),
            "with_email": sum(1 for c in people if c.get("email")),
            "tier_a": sum(1 for a in accounts if (a.get("score") or {}).get("tier") == "A"),
            "cost_usd": summary.get("cost_usd"), "seconds": summary.get("seconds"),
            "has_contact_step": any(c.get("email_source") is not None or c.get("is_general") for c in people),
            "partial": bool(summary.get("partial")),
        }
        seen[digest] = entry
        out.append(entry)
    return out


def _reset_time() -> float:
    try:
        return float(json.loads(WORKED_RESET.read_text()).get("reset_at") or 0)
    except (OSError, ValueError, AttributeError):
        return 0.0


def worked_districts() -> dict[str, dict]:
    """Districts already researched in saved runs (since the last Start fresh), keyed by
    NCES LEA ID. "New accounts only" skips these."""
    reset_at = _reset_time()
    out: dict[str, dict] = {}
    for r in list_runs():
        if reset_at and (r["finished_at"] or 0) <= reset_at:
            continue
        path = run_path(r["id"])
        run = read_run(path) if path else None
        for a in ((run or {}).get("done") or {}).get("accounts") or []:
            if a.get("leaid"):
                out.setdefault(str(a["leaid"]), {"name": a.get("display_name"), "run": r["id"]})
    return out


def reset_worked() -> None:
    """Start fresh: every district becomes eligible again. Saved runs are kept."""
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    WORKED_RESET.write_text(json.dumps({"reset_at": time.time()}))


# --------------------------------------------------------------------------- scoring

def score_account(acct: dict) -> dict:
    """timing (40) + fit (35) + intent (25). Each point has a human-readable reason."""
    p = acct.get("profile") or {}
    reasons: list[tuple[str, int, str]] = []   # (bucket, points, why)

    # timing: is there a reason to buy *now*?
    t = 0
    open_procurement = [x for x in p.get("procurement", []) if x.get("status") in ("open", "planned", "passed")]
    if open_procurement:
        t += 18; reasons.append(("timing", 18, f"active procurement: {open_procurement[0]['title']}"))
    if p.get("grant_use_plan"):
        t += 12; reasons.append(("timing", 12, "published plan for the SVPP funds"))
    if p.get("incidents"):
        t += 10; reasons.append(("timing", 10, "recent safety incident on record"))
    timing = min(t, 40)

    # fit: budget and size
    f = 0
    amount = int(acct["award_amount"])
    pts = 20 if amount >= 400_000 else 12 if amount >= 150_000 else 6
    f += pts; reasons.append(("fit", pts, f"${amount:,} SVPP award"))
    enrollment = _to_int(acct.get("enrollment"))
    if enrollment:
        pts = 15 if enrollment >= 5000 else 10 if enrollment >= 2000 else 6 if enrollment >= 500 else 3
        f += pts; reasons.append(("fit", pts, f"{enrollment:,} students"))
    fit = min(f, 35)

    # intent / reachability: can we actually start a conversation?
    i = 0
    contacts = [c for c in p.get("contacts", []) if not c.get("is_general")]   # a general inbox is not a buyer
    if contacts:
        i += 8; reasons.append(("intent", 8, f"buyer identified: {contacts[0]['title']}"))
    if any(c.get("email") for c in contacts):
        i += 5; reasons.append(("intent", 5, "direct email found"))
    if p.get("safety_stack"):
        i += 7; reasons.append(("intent", 7, "existing security stack known"))
    conf = float(p.get("confidence") or 0)
    i += round(conf * 5)
    intent = min(i, 25)

    total = timing + fit + intent
    tier = "A" if total >= 70 else "B" if total >= 50 else "C"
    return {"timing": timing, "fit": fit, "intent": intent, "total": total, "tier": tier,
            "reasons": [{"bucket": b, "points": pts, "why": w} for b, pts, w in reasons]}


def pick_wedge(acct: dict) -> tuple[str, str]:
    """Lead with the category they *don't* already cover; plan text can override."""
    p = acct.get("profile") or {}
    covered = {CATEGORY_TO_WEDGE.get(s.get("category")) for s in p.get("safety_stack", [])}
    plan = (p.get("grant_use_plan") or "").lower()
    if any(k in plan for k in ("panic", "notification", "alert", "communication", "reunification")):
        return "Emergency Mgmt", "SVPP plan mentions alerting / emergency communication"
    if any(k in plan for k in ("camera", "video", "surveillance")):
        return "Video", "SVPP plan mentions cameras / video"
    if any(k in plan for k in ("access", "door", "lock", "visitor", "entry", "vestibule")):
        return "Access", "SVPP plan mentions access control / secure entry"
    for w in ("Emergency Mgmt", "Video", "Access"):
        if w not in covered:
            why = "no emergency-comms vendor found" if w == "Emergency Mgmt" else f"no {w.lower()} vendor found"
            return w, why
    return "Emergency Mgmt", "all categories covered; lead with platform consolidation"


def apply_score(acct: dict, partners: dict) -> None:
    """Score, product wedge, owner and the short "why now" line, in place."""
    acct["score"] = score_account(acct)
    acct["wedge"], acct["wedge_reason"] = pick_wedge(acct)
    acct["routed_to"] = route(acct, partners)
    top = [r["why"] for r in sorted(acct["score"]["reasons"], key=lambda r: -r["points"])[:3]]
    acct["why_now"] = "; ".join(top)


def route(acct: dict, partners: dict) -> str:
    enrollment = _to_int(acct.get("enrollment")) or 0
    if enrollment > AE_ENROLLMENT_THRESHOLD:
        return "Enterprise AE"
    partner = partners.get(acct["state"])
    return f"Partner: {partner['partner_name']}" if partner else "Territory SDR"


# --------------------------------------------------------------------------- HubSpot export

COMPANY_COLUMNS = [
    "Company name", "Company Domain Name", "Phone Number", "Street Address", "City",
    "State/Region", "Postal Code", "Country/Region", "Industry", "Lifecycle Stage", "Description", "Grant Program", "Grant Amount",
    "Signal Score", "Signal Tier", "Score Breakdown", "Product Wedge", "Why Now",
    "Routed To", "Student Enrollment", "Number of Schools", "NCES LEA ID",
    "Current Safety Stack", "Open Procurement", "Research Confidence", "Research Sources",
    "Outreach Draft",
]
CONTACT_COLUMNS = [
    "First Name", "Last Name", "Job Title", "Email", "Email Source", "Email Status",
    "Guessed Email", "Phone Number", "LinkedIn URL", "Company name", "Company Domain Name",
    "State/Region", "Lifecycle Stage", "Lead Status", "Source URL",
]
EMAIL_SOURCE_LABELS = {"website": "District website", "apollo": "Apollo",
                       "general": "District website (general inbox)"}


def company_row(a: dict) -> dict:
    p = a.get("profile") or {}
    s = a.get("score") or {}
    return {
        "Company name": a["display_name"],
        "Company Domain Name": p.get("website_domain") or "",
        "Phone Number": a.get("district_phone") or "",
        "Street Address": (a.get("street") or "").title(),
        "City": p.get("city") or (a.get("city") or "").title(),
        "State/Region": a["state"],
        "Postal Code": a.get("zip") or "",
        "Country/Region": "United States",
        "Industry": "Primary/Secondary Education" if "school" in (p.get("entity_type") or "school").lower()
                    else "Government Administration",
        "Lifecycle Stage": "Lead",
        "Description": p.get("summary") or "",
        "Grant Program": "DOJ COPS SVPP 2025",
        "Grant Amount": a["award_amount"],
        "Signal Score": s.get("total", ""),
        "Signal Tier": s.get("tier", ""),
        "Score Breakdown": f"timing {s.get('timing', 0)}/40, fit {s.get('fit', 0)}/35, intent {s.get('intent', 0)}/25",
        "Product Wedge": a.get("wedge", ""),
        "Why Now": a.get("why_now", ""),
        "Routed To": a.get("routed_to", ""),
        "Student Enrollment": a.get("enrollment") or "",
        "Number of Schools": a.get("number_of_schools") or "",
        "NCES LEA ID": a.get("leaid") or "",
        "Current Safety Stack": "; ".join(f"{x['vendor']} ({x['category']})" for x in p.get("safety_stack", [])),
        "Open Procurement": "; ".join(f"{x['title']} [{x['status']}]" for x in p.get("procurement", [])),
        "Research Confidence": p.get("confidence", ""),
        "Research Sources": "; ".join(p.get("sources", [])),
        "Outreach Draft": a.get("email", ""),
    }


def contact_rows(a: dict) -> list[dict]:
    p = a.get("profile") or {}
    rows = []
    for c in p.get("contacts", []):
        if c.get("is_general"):
            # e.g. "Main office" / "Peoria Unified School District 11": readable in HubSpot's contact list
            first, last = "Main office", a["display_name"]
        else:
            parts = re.sub(r"^(dr|mr|mrs|ms)\.?\s+", "", (c.get("name") or "").strip(), flags=re.I).split()
            first, last = (parts[0] if parts else ""), (" ".join(parts[1:]) if len(parts) > 1 else "")
        rows.append({
            "First Name": first,
            "Last Name": last,
            "Job Title": c.get("title") or "",
            # Only published or Apollo-sourced addresses go in Email; a guess stays in its own column.
            "Email": c.get("email") or "",
            "Email Source": EMAIL_SOURCE_LABELS.get(c.get("email_source"), ""),
            "Email Status": c.get("email_status") or "",
            "Guessed Email": c.get("guessed_email") or "",
            "Phone Number": c.get("phone") or a.get("district_phone") or "",
            "LinkedIn URL": c.get("linkedin_url") or "",
            "Company name": a["display_name"],
            "Company Domain Name": p.get("website_domain") or "",
            "State/Region": a["state"],
            "Lifecycle Stage": "Lead",
            "Lead Status": "New",
            "Source URL": c.get("source_url") or "",
        })
    return rows


def to_csv(rows: list[dict], columns: list[str]) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue()


# --------------------------------------------------------------------------- the run

class Stopped(Exception):
    """Raised inside the run when the presenter presses Stop."""


class Run:
    def __init__(self, mode: str = "live", top_n: int = 5, replay_speed: float = 1.0,
                 source: Path | None = None, new_only: bool = False):
        self.mode = mode
        self.source = source            # replay a specific saved run instead of the latest
        self.new_only = new_only        # skip districts already in saved runs; keep partial results
        self._queue: list[dict] = []
        self._resolved: list[dict] = []
        self.top_n = top_n
        self.replay_speed = replay_speed
        self.events: list[dict] = []
        self.cond = threading.Condition()
        self.finished = False
        self.accounts: list[dict] = []
        self.started = time.time()
        self._lock = threading.Lock()
        self._cost = 0.0
        self._searches = 0
        self._apollo_credits = 0
        self._record = None
        self._research_cfg = 0
        self._stop = threading.Event()

    # --- stop ------------------------------------------------------------
    def stop(self) -> None:
        self._stop.set()

    def _check(self) -> None:
        """Called between stages and inside every streaming loop. Raising inside a
        `with ...stream()` block closes that HTTP stream, so a stop takes effect
        at the next event rather than after the current Claude call finishes."""
        if self._stop.is_set():
            raise Stopped()

    # --- event log -------------------------------------------------------
    def emit(self, type_: str, **data) -> None:
        ev = {"i": len(self.events), "t": round(time.time() - self.started, 3), "type": type_, **data}
        with self.cond:
            ev["i"] = len(self.events)
            self.events.append(ev)
            if self._record:
                self._record.write(json.dumps(ev) + "\n")
                self._record.flush()
            self.cond.notify_all()

    def log(self, stage: str, msg: str, level: str = "info") -> None:
        self.emit("log", stage=stage, msg=msg, level=level)

    def add_cost(self, usd: float, searches: int = 0) -> None:
        with self._lock:
            self._cost += usd
            self._searches += searches
            cost, n = self._cost, self._searches
        self.emit("meter", cost_usd=round(cost, 4), searches=n, apollo_credits=self._apollo_credits)

    def wait_events(self, start: int, timeout: float = 15.0) -> list[dict]:
        with self.cond:
            if len(self.events) <= start and not self.finished:
                self.cond.wait(timeout)
            return self.events[start:]

    def wait_finished(self, timeout: float) -> bool:
        with self.cond:
            return self.cond.wait_for(lambda: self.finished, timeout)

    def start(self) -> None:
        threading.Thread(target=self._run_safe, daemon=True).start()

    def _run_safe(self) -> None:
        try:
            if self.mode == "replay":
                self._replay()
            else:
                RUNS_DIR.mkdir(parents=True, exist_ok=True)
                tmp = RUNS_DIR / "recording.jsonl"
                saved_partial = 0
                try:
                    with open(tmp, "w") as rec:
                        self._record = rec
                        try:
                            self._live()
                        except Exception:
                            # Stopped, or something failed later on. With "New accounts only",
                            # contacts already found are kept: the finished accounts are written
                            # as this recording's result before the run ends.
                            if self.new_only:
                                try:
                                    saved_partial = self._save_partial()
                                except Exception:
                                    traceback.print_exc()
                            raise
                        finally:
                            self._record = None
                except Exception:
                    if saved_partial:
                        ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
                        shutil.copy(tmp, ARCHIVE_DIR / time.strftime("run_%Y-%m-%d_%H%M%S.jsonl"))
                    tmp.unlink(missing_ok=True)   # never replaces last_run: Replay keeps the last complete run
                    self._saved_partial = saved_partial
                    raise
                tmp.replace(LAST_RUN)
                # keep every complete live run, named by when it finished, so earlier runs
                # can be shown or turned into a report later (make_report.py <file>)
                ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
                shutil.copy(LAST_RUN, ARCHIVE_DIR / time.strftime("run_%Y-%m-%d_%H%M%S.jsonl"))
        except Stopped:
            with self._lock:
                cost = self._cost
            self.emit("stopped", seconds=round(time.time() - self.started, 1), cost_usd=round(cost, 3),
                      saved_accounts=getattr(self, "_saved_partial", 0))
        except Exception as e:  # surface any failure on screen rather than hanging the UI
            traceback.print_exc()
            # our own RuntimeErrors are already written for people; show other errors with their type
            msg = str(e) if type(e) is RuntimeError else f"{type(e).__name__}: {e}"
            self.emit("error", msg=msg, friendly=type(e) is RuntimeError,
                      saved_accounts=getattr(self, "_saved_partial", 0))
        finally:
            with self.cond:
                self.finished = True
                self.cond.notify_all()

    # --- replay ------------------------------------------------------------
    def _replay(self) -> None:
        src = self.source or replay_source()
        if not src:
            raise RuntimeError("No recorded run to replay yet. Do one live run first.")
        recorded = [json.loads(line) for line in src.read_text().splitlines() if line.strip()]
        self.emit("run", mode="replay", source=src.name, top_n=None)
        prev_t = 0.0
        for ev in recorded:
            if ev["type"] == "run":
                continue
            gap = max(0.0, ev["t"] - prev_t) / self.replay_speed
            if self._stop.wait(min(gap, 2.5)):   # compress long silent gaps; wake early on Stop
                raise Stopped()
            prev_t = ev["t"]
            data = {k: v for k, v in ev.items() if k not in ("i", "t", "type")}
            self.emit(ev["type"], **data)
            if ev["type"] == "done":
                self.accounts = data.get("accounts", [])

    # --- live --------------------------------------------------------------
    def _live(self) -> None:
        import anthropic
        key = api_key()
        self.client = anthropic.Anthropic(max_retries=4, **({"api_key": key} if key else {}))
        self.emit("run", mode="live", top_n=self.top_n, started_at=round(time.time()),
                  models={"research": RESEARCH_MODEL, "draft": DRAFT_MODEL, "match": ADJUDICATION_MODEL})

        grantees = self._stage_ingest()
        by_state = self._stage_reference(grantees)
        resolved = self._stage_match(grantees, by_state)
        self._resolved = resolved
        queue = self._select(resolved)
        self._queue = queue
        self._stage_research(queue)
        self._stage_enrich(queue)
        self._stage_score(queue)
        self._stage_draft(queue)
        self._stage_export(queue, resolved)

    def _stage(self, stage: str, status: str, **summary) -> None:
        self._check()
        self.emit("stage", stage=stage, status=status, summary=summary)

    def _pause(self, seconds: float) -> None:
        """Presentation pacing that still responds to Stop immediately."""
        if self._stop.wait(seconds):
            raise Stopped()

    def _stage_ingest(self) -> list[dict]:
        self._stage("ingest", "running")
        self.log("ingest", "Source: DOJ COPS Office, 2025 School Violence Prevention Program award list (PDF)")
        if not GRANTEES_CSV.exists():
            import parse_awards
            self.log("ingest", "Downloading + parsing award PDF (character-level table reconstruction)")
            parse_awards.main()
        with open(GRANTEES_CSV, newline="") as f:
            grantees = list(csv.DictReader(f))
        total = sum(int(g["award_amount"]) for g in grantees)
        self.log("ingest", f"{len(grantees)} awards, ${total:,} in total, matching the PDF's own summary page")
        for i in range(0, len(grantees), 24):     # stream the table in so it visibly fills
            self.emit("awards", rows=grantees[i:i + 24])
            self._pause(0.12)
        self._stage("ingest", "done", awards=len(grantees), total=total,
                    states=len({g["state"] for g in grantees}))
        return grantees

    def _stage_reference(self, grantees: list[dict]) -> dict:
        self._stage("reference", "running")
        self.log("reference", "Loading the federal school district directory (NCES, via the Urban Institute)")
        import nces
        if not nces.cache_is_current():
            self.log("reference", "Downloading district records with main phone numbers (one time, about a minute)")
            nces.main()
        by_state = match.load_districts_by_state()
        n = sum(len(v) for v in by_state.values())
        self.log("reference", f"{n:,} districts across {len(by_state)} states, with enrollment, "
                              f"school counts and main phone numbers")
        self._pause(0.6)
        self._stage("reference", "done", districts=n, states=len(by_state))
        return by_state

    def _stage_match(self, grantees: list[dict], by_state: dict) -> list[dict]:
        self._stage("match", "running")
        self.log("match", "Matching each grant recipient to its school district")
        resolved, to_adjudicate = [], []
        for g in grantees:
            scored = match.best_candidates(g["recipient"], by_state.get(g["state"], []))
            decision = match.classify(scored) if scored else "review"
            rec = {**g, "decision": decision, "score": round(scored[0][0], 1) if scored else 0,
                   "candidates": scored}
            resolved.append(rec)
            if decision == "auto":
                self._attach(rec, scored[0][1], "auto", "same name")
            elif decision == "adjudicate":
                to_adjudicate.append(rec)
            else:
                rec["method"] = "review"
                rec["reason"] = ("a city, county or agency, not a school district" if match.looks_non_district(g["recipient"])
                                 else "no likely school district found")
        auto = [r for r in resolved if r["decision"] == "auto"]
        for i in range(0, len(auto), 20):
            self.emit("matches", rows=[self._match_view(r) for r in auto[i:i + 20]])
            self._pause(0.08)
        self.log("match", f"{len(auto)} matched by name; {len(to_adjudicate)} unclear ones sent to Claude")

        def adjudicate(rec):
            self._check()
            chosen, reason = match.adjudicate_with_claude(
                self.client, rec["recipient"], rec["state"], rec["candidates"])
            return rec, chosen, reason

        with ThreadPoolExecutor(max_workers=6) as pool:
            futures = [pool.submit(adjudicate, r) for r in to_adjudicate]
            for fut in as_completed(futures):
                try:
                    rec, chosen, reason = fut.result()
                except Stopped:
                    continue
                except Exception as e:
                    rec, chosen, reason = None, None, str(e)
                if rec is None:
                    continue
                if chosen:
                    self._attach(rec, chosen, "claude", reason)
                else:
                    rec["method"], rec["reason"] = "claude_reject", reason
                self.emit("matches", rows=[self._match_view(rec)])
        self._check()
        self.add_cost(len(to_adjudicate) * 0.0004)   # ~600 in / 80 out tokens on Haiku

        review = [r for r in resolved if r.get("method") == "review"]
        self.emit("matches", rows=[self._match_view(r) for r in review])
        matched = [r for r in resolved if r.get("leaid")]
        self._stage("match", "done", matched=len(matched), total=len(resolved),
                    auto=len(auto), claude=sum(1 for r in resolved if r.get("method") == "claude"),
                    review=len(resolved) - len(matched))
        return resolved

    def _attach(self, rec: dict, district: dict, method: str, reason: str) -> None:
        rec.update(method=method, reason=reason, leaid=district["leaid"],
                   district_name=district["district_name"], enrollment=district.get("enrollment"),
                   number_of_schools=district.get("number_of_schools"),
                   city=district.get("city"), county=district.get("county_name"),
                   district_phone=district.get("phone") or None,
                   street=district.get("street") or None, zip=district.get("zip") or None)

    @staticmethod
    def _match_view(r: dict) -> dict:
        return {"recipient": r["recipient"], "state": r["state"], "method": r.get("method"),
                "district": r.get("district_name"), "score": r["score"], "reason": r.get("reason"),
                "enrollment": r.get("enrollment")}

    def _select(self, resolved: list[dict]) -> list[dict]:
        """Spend research budget where the money and the seats are."""
        def prescore(r):
            return (int(r["award_amount"]), _to_int(r.get("enrollment")) or 0)
        matched = sorted((r for r in resolved if r.get("leaid")), key=prescore, reverse=True)
        skipped = 0
        if self.new_only:
            worked = worked_districts()
            fresh = [r for r in matched if str(r["leaid"]) not in worked]
            skipped = len(matched) - len(fresh)
            if not fresh:
                raise RuntimeError("Every matched district has already been researched. Turn off "
                                   "New accounts, or choose Start fresh in Past results")
            matched = fresh
            self.log("research", f"New accounts only: skipping {skipped} district"
                                 f"{'' if skipped == 1 else 's'} already in Past results")
        queue = []
        for idx, r in enumerate(matched[: self.top_n]):
            name = r["recipient"]
            queue.append({
                "id": f"a{idx}", "recipient": name, "display_name": name, "state": r["state"],
                "award_amount": r["award_amount"], "leaid": r["leaid"],
                "district_name": r["district_name"], "enrollment": r.get("enrollment"),
                "number_of_schools": r.get("number_of_schools"), "city": r.get("city"),
                "county": r.get("county"), "district_phone": r.get("district_phone"),
                "street": r.get("street"), "zip": r.get("zip"),
            })
        self.log("research", f"Researching the top {len(queue)} of {len(matched)} "
                             f"{'remaining' if skipped else 'matched'} accounts, ranked by award size, then enrollment")
        self.emit("queue", accounts=queue)
        return queue

    # --- research ------------------------------------------------------------
    def _stage_research(self, queue: list[dict]) -> None:
        self._stage("research", "running")
        self.log("research", f"Claude is searching the web, {RESEARCH_WORKERS} accounts at a time")
        with ThreadPoolExecutor(max_workers=RESEARCH_WORKERS) as pool:
            futures = {pool.submit(self._research_one, a): a for a in queue}
            for fut in as_completed(futures):
                a = futures[fut]
                try:
                    fut.result()
                except Stopped:
                    continue
                except Exception as e:
                    traceback.print_exc()
                    a["profile"] = None
                    self.emit("research_error", id=a["id"], msg=f"{type(e).__name__}: {e}")
        self._check()
        ok = [a for a in queue if a.get("profile")]
        self._stage("research", "done", researched=len(ok),
                    contacts=sum(len(a["profile"]["contacts"]) for a in ok),
                    sources=sum(len(a["profile"]["sources"]) for a in ok))

    def _research_one(self, a: dict) -> None:
        import anthropic
        aid = a["id"]
        self._check()
        started = time.time()
        self.emit("research_start", id=aid)
        enrollment = _to_int(a.get("enrollment"))
        user = (
            f"Account: {a['recipient']} ({a['state']})\n"
            f"NCES record: {a['district_name']}, LEA ID {a['leaid']}"
            + (f", {enrollment:,} students" if enrollment else "")
            + (f", {a['number_of_schools']} schools" if a.get("number_of_schools") else "")
            + (f", {a['city']}" if a.get("city") else "") + "\n"
            f"2025 SVPP award: ${int(a['award_amount']):,}\n\n"
            "Research this account and save the profile."
        )
        messages = [{"role": "user", "content": user}]
        tools = [
            {"type": "web_search_20260209", "name": "web_search", "max_uses": MAX_SEARCHES},
            {"type": "web_fetch_20260209", "name": "web_fetch", "max_uses": MAX_PAGE_READS},
            PROFILE_TOOL,
        ]
        profile = None
        total_cost = 0.0
        searches = 0
        # Preferred config first; if this key/org rejects an optional beta (narrated
        # progress updates, server-side refusal fallback), degrade instead of failing.
        configs = [
            {"betas": [FALLBACK_BETA, UPDATES_BETA], "fallbacks": "default",
             "thinking": {"type": "adaptive", "display": "updates"}},
            {"betas": [FALLBACK_BETA], "fallbacks": "default", "thinking": {"type": "adaptive"}},
            {"betas": [], "thinking": {"type": "adaptive"}},
        ]
        cfg_idx = self._research_cfg
        for turn in range(5):
            cfg = configs[cfg_idx]
            try:
                with self.client.beta.messages.stream(
                    model=RESEARCH_MODEL,
                    max_tokens=16000,
                    system=RESEARCH_SYSTEM,
                    tools=tools,
                    tool_choice={"type": "auto"},
                    output_config={"effort": "medium"},
                    messages=messages,
                    **cfg,
                ) as stream:
                    self._consume_research_stream(aid, stream)
                    msg = stream.get_final_message()
            except anthropic.BadRequestError as e:
                if cfg_idx + 1 < len(configs):
                    cfg_idx += 1
                    self._research_cfg = max(self._research_cfg, cfg_idx)
                    self.log("research", f"optional API feature unavailable, degrading: {e.message[:120]}", "warn")
                    continue
                raise
            n = getattr(getattr(msg.usage, "server_tool_use", None), "web_search_requests", 0) or 0
            c = _cost(RESEARCH_MODEL, msg.usage)
            total_cost += c
            searches += n
            self.add_cost(c, n)
            if msg.stop_reason == "refusal":
                raise RuntimeError("research request declined by the model")
            for b in msg.content:
                if b.type == "tool_use" and b.name == PROFILE_TOOL["name"]:
                    profile = b.input
            if profile is not None:
                break
            messages.append({"role": "assistant", "content": msg.content})
            if msg.stop_reason != "pause_turn":
                messages.append({"role": "user", "content": "Call save_account_profile now with what you found."})
        if profile is None:
            raise RuntimeError("no profile returned")
        profile = self._clean_profile(profile)
        a["profile"] = profile
        a["research_cost"] = round(total_cost, 4)
        a["research_seconds"] = round(time.time() - started, 1)
        a["searches"] = searches
        self.emit("research_done", id=aid, profile=profile, cost_usd=a["research_cost"],
                  seconds=a["research_seconds"], searches=searches)

    def _consume_research_stream(self, aid: str, stream) -> None:
        note_buf = ""
        for ev in stream:
            self._check()
            et = getattr(ev, "type", "")
            if et == "content_block_start":
                cb = ev.content_block
                if cb.type == "server_tool_use" and cb.name == "web_fetch":
                    self.emit("research_activity", id=aid, kind="fetch", text="reading page")
            elif et == "content_block_delta" and getattr(ev.delta, "type", "") == "thinking_delta":
                note_buf += ev.delta.thinking
            elif et == "content_block_stop":
                cb = ev.content_block
                if cb.type == "thinking" and (note_buf.strip() or getattr(cb, "thinking", "")):
                    text = (note_buf or cb.thinking).strip()
                    note_buf = ""
                    if text:
                        self.emit("research_activity", id=aid, kind="note", text=text[:280])
                elif cb.type == "server_tool_use":
                    inp = cb.input if isinstance(cb.input, dict) else {}
                    if cb.name == "web_search" and inp.get("query"):
                        self.emit("research_activity", id=aid, kind="search", text=inp["query"])
                    elif cb.name == "web_fetch" and inp.get("url"):
                        self.emit("research_activity", id=aid, kind="fetch", text=_domain(inp["url"]))
                elif cb.type == "web_search_tool_result":
                    content = cb.content
                    if isinstance(content, list):
                        results = [{"title": getattr(r, "title", ""), "url": getattr(r, "url", ""),
                                    "domain": _domain(getattr(r, "url", ""))} for r in content[:6]]
                        self.emit("research_activity", id=aid, kind="results", results=results)
                elif cb.type == "tool_use" and cb.name == PROFILE_TOOL["name"]:
                    self.emit("research_activity", id=aid, kind="note", text="Structuring findings into profile")
                elif cb.type == "fallback":
                    self.emit("research_activity", id=aid, kind="note", text="Switched to fallback model")

    @staticmethod
    def _clean_profile(p: dict) -> dict:
        p = dict(p)
        for key in ("contacts", "safety_stack", "incidents", "procurement", "sources", "staff_email_examples"):
            p[key] = list(p.get(key) or [])
        # a truncated tool call can leave half-filled entries; keep only real, named people
        p["contacts"] = [c for c in p["contacts"]
                         if isinstance(c, dict) and str(c.get("name") or "").strip()][:3]
        p["staff_email_examples"] = [e for e in p["staff_email_examples"]
                                     if isinstance(e, dict) and e.get("email")]
        if not isinstance(p.get("general_contact"), dict):
            p["general_contact"] = {}
        p["sources"] = list(dict.fromkeys(s for s in p["sources"] if s.startswith("http")))
        try:
            p["confidence"] = max(0.0, min(1.0, float(p.get("confidence") or 0)))
        except (TypeError, ValueError):
            p["confidence"] = 0.0
        if not p["sources"]:
            p["confidence"] = 0.0
        if p.get("website_domain"):
            p["website_domain"] = _domain(p["website_domain"] if "//" in p["website_domain"]
                                          else "//" + p["website_domain"]).strip("/")
        return p

    # --- enrich contacts ---------------------------------------------------------
    def _stage_enrich(self, queue: list[dict]) -> None:
        """District main line (NCES) -> emails printed on district sites (from research)
        -> Apollo for missing buyer emails -> guessed emails from the district's format."""
        import contacts
        self._stage("enrich", "running")
        apollo = contacts.apollo_from_env(log=lambda m, level="info": self.log("enrich", m, level))
        if apollo:
            self.log("enrich", f"Apollo fills missing work emails (up to {apollo.max_credits} credits this run)")
        else:
            self.log("enrich", "Apollo is not set up (no APOLLO_API_KEY): using published contacts and guessed formats only", "warn")
        totals = {"buyers": 0, "website": 0, "apollo": 0, "guessed": 0, "with_email": 0, "general": 0, "credits": 0}
        for a in queue:
            self._check()
            if not a.get("profile"):
                continue
            self.emit("enrich_start", id=a["id"])
            try:
                summary = contacts.enrich_account(a, apollo, lambda m: self.log("enrich", m))
            except contacts.ApolloError as e:
                self.log("enrich", f"{e}. Continuing without Apollo.", "warn")
                apollo = None
                summary = contacts.enrich_account(a, None, lambda m: self.log("enrich", m))
            except requests_errors() as e:
                self.log("enrich", f"Couldn't reach Apollo ({type(e).__name__}). Continuing without it.", "warn")
                apollo = None
                summary = contacts.enrich_account(a, None, lambda m: self.log("enrich", m))
            except Stopped:
                raise
            except Exception as e:
                # an Apollo problem must never end the run: finish this stage without it
                traceback.print_exc()
                self.log("enrich", f"Apollo lookup failed ({type(e).__name__}: {str(e)[:120]}). "
                                   f"Continuing without Apollo.", "warn")
                apollo = None
                summary = contacts.enrich_account(a, None, lambda m: self.log("enrich", m))
            for k in totals:
                totals[k] += summary[k]
            if summary["credits"]:
                with self._lock:
                    self._apollo_credits += summary["credits"]
                self.add_cost(0)
            a["enriched"] = True          # contacts found: safe to keep even if the run is stopped later
            self.emit("enrich_done", id=a["id"], contacts=a["profile"]["contacts"],
                      district_phone=a.get("district_phone"), summary=summary)
            self.log("enrich", f"{a['display_name']}: {summary['with_email']} of {summary['buyers']} buyers with email"
                               + (f" ({summary['apollo']} from Apollo)" if summary["apollo"] else "")
                               + (f", {summary['guessed']} guessed" if summary["guessed"] else "")
                               + ("; main office contact added" if summary["general"] else ""))
            self._pause(0.2)
        self._stage("enrich", "done", **totals)

    # --- score -----------------------------------------------------------------
    def _stage_score(self, queue: list[dict]) -> None:
        self._stage("score", "running")
        partners = load_partners()
        for a in queue:
            if not a.get("profile"):
                continue
            apply_score(a, partners)
            self.emit("scored", id=a["id"], score=a["score"], wedge=a["wedge"],
                      wedge_reason=a["wedge_reason"], routed_to=a["routed_to"], why_now=a["why_now"])
            self._pause(0.35)
        scored = [a for a in queue if a.get("score")]
        self._stage("score", "done", tier_a=sum(a["score"]["tier"] == "A" for a in scored),
                    avg=round(sum(a["score"]["total"] for a in scored) / max(len(scored), 1), 1))

    # --- draft -----------------------------------------------------------------
    def _stage_draft(self, queue: list[dict]) -> None:
        self._stage("draft", "running")
        ready = sorted((a for a in queue if a.get("score")), key=lambda a: -a["score"]["total"])
        self.log("draft", "Claude is drafting a first email for each account from its research")
        with ThreadPoolExecutor(max_workers=RESEARCH_WORKERS) as pool:
            for fut in as_completed([pool.submit(self._draft_one, a) for a in ready]):
                try:
                    fut.result()
                except Stopped:
                    continue
                except Exception as e:
                    traceback.print_exc()
                    self.log("draft", f"draft failed: {e}", level="warn")
        self._check()
        self._stage("draft", "done", drafted=sum(1 for a in ready if a.get("email")))

    def _draft_one(self, a: dict) -> None:
        self._check()
        p = a["profile"]
        contact = next((c for c in p["contacts"] if not c.get("is_general")), None)
        brief = {
            "account": a["display_name"], "state": a["state"],
            "svpp_award": f"${int(a['award_amount']):,}",
            "students": _to_int(a.get("enrollment")),
            "recipient_contact": contact and {"name": contact["name"], "title": contact["title"]},
            "summary": p.get("summary"), "grant_use_plan": p.get("grant_use_plan"),
            "current_security_stack": p.get("safety_stack"),
            "procurement": p.get("procurement"), "incidents": p.get("incidents"),
            "lead_with": f"{a['wedge']}: {WEDGES[a['wedge']]}",
            "sender_company": SENDER_COMPANY,
        }
        prompt = ("Research brief (JSON):\n" + json.dumps(brief, indent=1)
                  + "\n\nIf a contact is given, address them by first name; otherwise open with "
                    "'Hi there'. Never mention incidents involving harm to students directly; "
                    "refer to safety priorities instead.")
        self.emit("draft_start", id=a["id"])
        text = ""
        extra = {"betas": [FALLBACK_BETA], "fallbacks": "default"} if self._research_cfg < 2 else {"betas": []}
        with self.client.beta.messages.stream(
            model=DRAFT_MODEL, max_tokens=4000, system=DRAFT_SYSTEM,
            output_config={"effort": "low"},
            messages=[{"role": "user", "content": prompt}], **extra,
        ) as stream:
            for chunk in stream.text_stream:
                self._check()
                text += chunk
                self.emit("draft_delta", id=a["id"], text=chunk)
            msg = stream.get_final_message()
        self.add_cost(_cost(DRAFT_MODEL, msg.usage))
        a["email"] = text.strip()
        self.emit("draft_done", id=a["id"], email=a["email"])

    # --- partial save (New accounts only, stopped mid-run) ----------------------
    def _save_partial(self) -> int:
        """Write the accounts whose contacts were already found as this recording's result,
        directly to the file (not to the screen, which shows the stop). Returns how many."""
        ready = [a for a in self._queue if a.get("enriched") and a.get("profile")]
        if not ready or not self._record:
            return 0
        partners = load_partners()
        for a in ready:
            if not a.get("score"):
                apply_score(a, partners)
        final = sorted(ready, key=lambda a: -a["score"]["total"])
        with self._lock:
            cost, searches = self._cost, self._searches
        ev = {"i": len(self.events), "t": round(time.time() - self.started, 3), "type": "done",
              "accounts": final, "companies": [company_row(a) for a in final],
              "contacts": [c for a in final for c in contact_rows(a)],
              "summary": {"awards": len(self._resolved), "researched": len(final),
                          "matched": sum(1 for r in self._resolved if r.get("leaid")),
                          "cost_usd": round(cost, 3), "searches": searches,
                          "seconds": round(time.time() - self.started, 1), "partial": True}}
        self._record.write(json.dumps(ev) + "\n")
        self._record.flush()
        return len(final)

    # --- export ----------------------------------------------------------------
    def _stage_export(self, queue: list[dict], resolved: list[dict]) -> None:
        self._stage("export", "running")
        final = sorted((a for a in queue if a.get("score")), key=lambda a: -a["score"]["total"])
        self.accounts = final
        companies = [company_row(a) for a in final]
        contacts = [c for a in final for c in contact_rows(a)]
        self.log("export", f"{len(companies)} companies and {len(contacts)} contacts formatted for HubSpot import")
        self._pause(0.4)
        self._stage("export", "done", companies=len(companies), contacts=len(contacts))
        matched = sum(1 for r in resolved if r.get("leaid"))
        with self._lock:
            cost, searches = self._cost, self._searches
        self.emit("done", accounts=final, companies=companies, contacts=contacts,
                  summary={"awards": len(resolved), "matched": matched,
                           "researched": len(final), "cost_usd": round(cost, 3),
                           "searches": searches, "seconds": round(time.time() - self.started, 1)})


# --------------------------------------------------------------------------- module-level state

_current: Run | None = None
_current_lock = threading.Lock()


def start_run(mode: str, top_n: int, replay_speed: float = 1.0, source: Path | None = None,
              new_only: bool = False) -> Run:
    global _current
    with _current_lock:
        if _current and not _current.finished:
            raise RuntimeError("A run is already in progress")
        _current = Run(mode=mode, top_n=top_n, replay_speed=replay_speed, source=source,
                       new_only=new_only and mode == "live")
        _current.start()
        return _current


def current_run() -> Run | None:
    return _current


# --------------------------------------------------------------------------- headless CLI

def main() -> None:
    """Run once without the web UI and save a committable recording + HubSpot CSVs.

        python3 demo_engine.py [top_n]
    """
    import shutil
    import sys

    top_n = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    if not has_api_key():
        raise SystemExit("Set ANTHROPIC_API_KEY or DEMO_ANTHROPIC_API_KEY")
    run = start_run("live", top_n)
    i = 0
    while True:
        try:
            batch = run.wait_events(i, 5.0)
        except KeyboardInterrupt:
            print("\nStopping (closing open Claude requests)...", flush=True)
            run.stop()
            continue
        for ev in batch:
            i += 1
            if ev["type"] == "log":
                print(f"{ev['t']:7.1f}s  {ev['stage']:<9} {ev['msg']}", flush=True)
            elif ev["type"] in ("research_done", "research_error", "draft_done", "error"):
                extra = ev.get("msg") or f"{ev.get('searches', '')} searches ${ev.get('cost_usd', '')}"
                print(f"{ev['t']:7.1f}s  {ev['type']:<15} {ev.get('id', '')} {extra}", flush=True)
            elif ev["type"] == "done":
                print("summary:", json.dumps(ev["summary"]), flush=True)
            elif ev["type"] == "stopped":
                print(f"stopped after {ev['seconds']}s, ${ev['cost_usd']} spent; saved replay left unchanged", flush=True)
        if run.finished and i >= len(run.events):
            break
    if not run.accounts:
        raise SystemExit("run produced no accounts; recording not promoted")
    shutil.copy(LAST_RUN, SAMPLE_RUN)
    (RUNS_DIR / "sample_hubspot_companies.csv").write_text(
        to_csv([company_row(a) for a in run.accounts], COMPANY_COLUMNS))
    (RUNS_DIR / "sample_hubspot_contacts.csv").write_text(
        to_csv([c for a in run.accounts for c in contact_rows(a)], CONTACT_COLUMNS))
    print(f"saved {SAMPLE_RUN} and HubSpot CSVs in {RUNS_DIR}")


if __name__ == "__main__":
    main()
