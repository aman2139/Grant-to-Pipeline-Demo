"""Fuzzy-match SVPP grantees to NCES school districts by name + state.

Names are compared on their identity-bearing core ("Bisbee Unified School District #2"
and NCES "Bisbee Unified District (4169)" both reduce to "bisbee").

Score >= 90 with a clear runner-up gap: auto-accepted.
70 <= score < 90, a near-tie at the top, or a city/county/police recipient:
sent to Claude for adjudication (accept / reject, with a reason).
score < 70, no candidates, or Claude-rejected: written to data/review_queue.csv.
"""
import csv
import json
import os
import re
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv
from rapidfuzz import fuzz

load_dotenv()

DATA_DIR = Path(__file__).parent / "data"
GRANTEES_CSV = DATA_DIR / "grantees.csv"
DISTRICTS_CSV = DATA_DIR / "districts.csv"
MATCHES_CSV = DATA_DIR / "matches.csv"
REVIEW_QUEUE_CSV = DATA_DIR / "review_queue.csv"

AUTO_THRESHOLD = 90
REVIEW_THRESHOLD = 70
ADJUDICATION_MODEL = os.environ.get("MATCH_ADJUDICATION_MODEL", "claude-haiku-5-5")


def load_districts_by_state() -> dict[str, list[dict]]:
    by_state: dict[str, list[dict]] = {}
    with open(DISTRICTS_CSV, newline="") as f:
        for row in csv.DictReader(f):
            by_state.setdefault(row["state"], []).append(row)
    return by_state


# Generic words that carry no identity: "Bisbee Unified School District #2" and
# NCES's "Bisbee Unified District (4169)" both reduce to the core name "bisbee".
_GENERIC = re.compile(
    r"\b(school|schools|sch|district|dist|unified|independent|consolidated|cons|"
    r"public|city|community|comm|board|of|education|the|inc|isd|usd|cusd|ccsd|sd|"
    r"esd|uhs|h|s|no|number|county|co|elementary|union|high|central|area|regional|"
    r"local|corporation|corp|department|dept|township|twp|borough|parish|system|"
    r"systems|unit|charter|academy|reorganized|joint|special|communities|grade|con|"
    r"service|r|c)\b"
)


@lru_cache(maxsize=None)
def normalize(name: str) -> str:
    s = name.lower()
    s = re.sub(r"\([^)]*\)", " ", s)   # NCES ids: "(4310)"
    s = re.sub(r"\bdba\b.*", " ", s)
    s = re.sub(r"#\s*\w+", " ", s)
    s = re.sub(r"\b[ivx]+\b(?=\s|$)", " ", s)  # R-III / R-VII roman suffixes
    s = re.sub(r"\b\d+[a-z]?\b", " ", s)
    s = re.sub(r"\bst\.?\s", "saint ", s)
    s = re.sub(r"\bmt\.?\s", "mount ", s)
    s = s.replace("&", " and ")
    s = re.sub(r"[^a-z ]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


@lru_cache(maxsize=None)
def core_name(name: str) -> str:
    return re.sub(r"\s+", " ", _GENERIC.sub(" ", normalize(name))).strip()


def name_score(a: str, b: str) -> float:
    """0-100 similarity on identity-bearing tokens, not boilerplate."""
    ca, cb = core_name(a), core_name(b)
    na, nb = normalize(a), normalize(b)
    if not ca or not cb:
        return fuzz.token_sort_ratio(na, nb) * 0.8
    if ca == cb:
        return 95.0 + 5.0 * fuzz.token_sort_ratio(na, nb) / 100
    return 0.7 * fuzz.ratio(ca, cb) + 0.3 * fuzz.token_sort_ratio(na, nb)


# Recipients that are governments / agencies, not school districts. A name hit
# ("Burke, County of" vs "Burke County Schools") is a different legal entity, so
# these never auto-accept: they're capped into the Claude adjudication band.
NON_DISTRICT = re.compile(
    r"(\b(city|county|town|village) of\b|,\s*(city|county|town|village) of|police|sheriff|"
    r"fiscal court|commission|department|tribe|nation\b|pueblo|foundation|justice)",
    re.IGNORECASE,
)


def looks_non_district(name: str) -> bool:
    return bool(NON_DISTRICT.search(name))


def best_candidates(name: str, candidates: list[dict], top_n: int = 3) -> list[tuple[float, dict]]:
    cap = AUTO_THRESHOLD - 1 if looks_non_district(name) else 100
    scored = [(min(name_score(name, c["district_name"]), cap), c) for c in candidates]
    scored.sort(key=lambda x: x[0], reverse=True)
    return scored[:top_n]


def classify(scored: list[tuple[float, dict]]) -> str:
    """'auto' | 'adjudicate' | 'review' for a best_candidates() result.

    A confident top hit is still sent to Claude when the runner-up is nearly as
    good (two NCES districts both named "Big Sandy ISD", "Gasconade Co. R-I" vs
    "R-II"): string similarity can't break that tie, context can.
    """
    top = scored[0][0]
    runner_up = scored[1][0] if len(scored) > 1 else 0
    if top >= AUTO_THRESHOLD and runner_up < top - 3:
        return "auto"
    if top >= REVIEW_THRESHOLD:
        return "adjudicate"
    return "review"


ADJUDICATION_SCHEMA = {
    "type": "object",
    "properties": {
        "choice": {"type": "integer", "description": "1-based candidate number, or 0 for none"},
        "reason": {"type": "string", "description": "One short sentence explaining the decision"},
    },
    "required": ["choice", "reason"],
    "additionalProperties": False,
}


def adjudicate_with_claude(client, recipient: str, state: str,
                           candidates: list[tuple[float, dict]]) -> tuple[dict | None, str]:
    """Ask Claude which NCES record (if any) is the same legal entity.

    Returns (chosen district row or None, one-sentence reason).
    """
    options = "\n".join(
        f"{i+1}. {c['district_name']} (county: {c.get('county_name') or 'unknown'}, "
        f"city: {c.get('city') or 'unknown'}, enrollment: {c.get('enrollment') or 'unknown'})"
        for i, (_, c) in enumerate(candidates)
    )
    prompt = (
        f"A DOJ School Violence Prevention Program grant recipient named \"{recipient}\" "
        f"({state}) needs to be matched to its NCES school district record.\n\n"
        f"Candidates:\n{options}\n\n"
        f"Pick the candidate that is the SAME legal entity as the recipient. A city, county "
        f"government, police department or tribe is not the same entity as a school district "
        f"that shares its name -- answer 0 in that case, or if no candidate is the recipient."
    )
    resp = client.messages.create(
        model=ADJUDICATION_MODEL,
        max_tokens=2000,
        output_config={"effort": "low",
                       "format": {"type": "json_schema", "schema": ADJUDICATION_SCHEMA}},
        messages=[{"role": "user", "content": prompt}],
    )
    if resp.stop_reason == "refusal":
        return None, "model declined to adjudicate"
    text = next((b.text for b in resp.content if b.type == "text"), "{}")
    try:
        data = json.loads(text)
        choice, reason = int(data.get("choice", 0)), str(data.get("reason", ""))
    except (ValueError, TypeError):
        choice, reason = 0, "unparseable adjudication response"
    if 1 <= choice <= len(candidates):
        return candidates[choice - 1][1], reason
    return None, reason


def main() -> None:
    districts_by_state = load_districts_by_state()

    with open(GRANTEES_CSV, newline="") as f:
        grantees = list(csv.DictReader(f))

    client = None
    counts = {"auto": 0, "claude_accept": 0, "claude_reject": 0, "no_candidates": 0, "below_threshold": 0}
    matches, review_queue = [], []

    for g in grantees:
        candidates = districts_by_state.get(g["state"], [])
        if not candidates:
            counts["no_candidates"] += 1
            review_queue.append({**g, "reason": "no districts cached for state", "best_score": ""})
            continue

        scored = best_candidates(g["recipient"], candidates)
        top_score, top_match = scored[0]

        decision = classify(scored)

        if decision == "auto":
            counts["auto"] += 1
            matches.append({**g, "matched_leaid": top_match["leaid"],
                             "matched_district_name": top_match["district_name"],
                             "match_score": round(top_score, 1), "match_method": "auto"})
            continue

        if decision == "adjudicate":
            if client is None:
                import anthropic
                client = anthropic.Anthropic()
            chosen, reason = adjudicate_with_claude(client, g["recipient"], g["state"], scored)
            if chosen:
                counts["claude_accept"] += 1
                matches.append({**g, "matched_leaid": chosen["leaid"],
                                 "matched_district_name": chosen["district_name"],
                                 "match_score": round(top_score, 1), "match_method": "claude"})
            else:
                counts["claude_reject"] += 1
                review_queue.append({**g, "reason": f"claude rejected all candidates: {reason}",
                                      "best_score": round(top_score, 1)})
            continue

        counts["below_threshold"] += 1
        review_queue.append({**g, "reason": "below fuzzy-match threshold",
                              "best_score": round(top_score, 1)})

    DATA_DIR.mkdir(exist_ok=True)
    if matches:
        with open(MATCHES_CSV, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(matches[0].keys()))
            writer.writeheader()
            writer.writerows(matches)
    if review_queue:
        with open(REVIEW_QUEUE_CSV, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(review_queue[0].keys()))
            writer.writeheader()
            writer.writerows(review_queue)

    total = len(grantees)
    matched = counts["auto"] + counts["claude_accept"]
    print(f"Matched {matched}/{total} ({matched/total:.1%})")
    print(f"  auto (>=90, clear):       {counts['auto']}")
    print(f"  claude-accepted: {counts['claude_accept']}")
    print(f"  claude-rejected: {counts['claude_reject']}")
    print(f"  below threshold (<70):   {counts['below_threshold']}")
    print(f"  no districts for state:  {counts['no_candidates']}")
    print(f"-> {MATCHES_CSV} ({len(matches)} rows)")
    print(f"-> {REVIEW_QUEUE_CSV} ({len(review_queue)} rows)")


if __name__ == "__main__":
    main()
