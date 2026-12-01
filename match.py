"""Fuzzy-match SVPP grantees to NCES school districts by name + state.

Names are normalized before scoring (NCES abbreviations expanded, generic tokens
like "school district"/"board of education" and NCES id suffixes dropped) so the
score reflects the distinctive part of the name ("north palos 117"), not shared
boilerplate.

Non-district recipient (police dept, city/county government, commission,
  foundation): never matched, written to the review queue (the LLM was
  inconsistent about rejecting these).
Ranked by WRatio (tolerates subsets/abbreviations) on normalized names:
  >= 90 and full-name token_sort_ratio >= 90: auto-accepted. Subset matches
    ("south carroll county" vs "carroll county") and disagreeing numbers
    (SD 117 vs SD 118) fall through to the LLM.
  70 <= score: top-5 candidates sent to the LLM (llm.py) to accept / reject.
  score < 70, no candidates, or LLM-rejected: written to data/review_queue.csv.
"""
import csv
import os
import re
from pathlib import Path

from dotenv import load_dotenv
from pydantic import BaseModel, Field
from rapidfuzz import fuzz

import llm

load_dotenv()

DATA_DIR = Path(__file__).parent / "data"
GRANTEES_CSV = DATA_DIR / "grantees.csv"
DISTRICTS_CSV = DATA_DIR / "districts.csv"
MATCHES_CSV = DATA_DIR / "matches.csv"
REVIEW_QUEUE_CSV = DATA_DIR / "review_queue.csv"

AUTO_THRESHOLD = 90
REVIEW_THRESHOLD = 70
TOP_N_CANDIDATES = 5

# NCES / grant-list abbreviations -> canonical token (applied per token).
ABBREVIATIONS = {
    "elem": "elementary", "el": "elementary", "h": "high", "hs": "high",
    "jt": "joint", "co": "county", "twp": "township", "reg": "regional",
    "voc": "vocational", "tech": "technical", "cty": "county", "mt": "mount", "st": "saint",
}
# Boilerplate tokens that carry no identity (removed after abbreviation expansion).
GENERIC_TOKENS = {
    "school", "schools", "sch", "district", "dist", "sd", "isd", "usd", "cusd", "ccsd",
    "chsd", "independent", "unit", "board", "of", "education", "public", "the", "inc", "corporation",
    "corp", "community", "comm", "consolidated", "cons", "con", "no", "number", "system",
    "systems", "dba", "and", "s",
}
NON_DISTRICT_RE = re.compile(
    r"\b(police|sheriff|department|commission|court|city of|county of|town of|village of|"
    r"borough of|township of|foundation|university|college|services|attorney)\b"
    r"|, (city|county|town|village|borough|township) of\b",
    re.IGNORECASE,
)
# None -> llm.py's LLM_MODEL_FAST default.
ADJUDICATION_MODEL = os.environ.get("MATCH_ADJUDICATION_MODEL") or None


class Adjudication(BaseModel):
    choice: int = Field(description="1-based number of the matching candidate, or 0 if none match")


def load_districts_by_state() -> dict[str, list[dict]]:
    by_state: dict[str, list[dict]] = {}
    with open(DISTRICTS_CSV, newline="") as f:
        for row in csv.DictReader(f):
            row["_norm"] = normalize(row["district_name"])
            by_state.setdefault(row["state"], []).append(row)
    return by_state


def normalize(name: str) -> str:
    name = re.sub(r"\(\d+\)\s*$", "", name)          # NCES "(4287)" id suffix
    name = re.sub(r"\bdba\b.*$", "", name, flags=re.IGNORECASE)
    name = name.lower().replace("&", " and ")
    name = re.sub(r"\bh\s*s\b", "high", name)          # "Billings H S"
    tokens = re.findall(r"[a-z0-9]+(?:-[a-z0-9]+)*", name.replace("'", ""))
    tokens = [ABBREVIATIONS.get(t, t) for t in tokens]
    core = [t for t in tokens if t not in GENERIC_TOKENS]
    return " ".join(core) or " ".join(tokens)


def display_name(district_name: str) -> str:
    """NCES name without its trailing "(4287)" state-id suffix, for UI/emails."""
    return re.sub(r"\s*\(\d+\)\s*$", "", district_name)


def numbers(normalized: str) -> set[str]:
    return set(re.findall(r"\d+", normalized))


def best_candidates(name: str, candidates: list[dict], top_n: int = TOP_N_CANDIDATES) -> list[tuple[float, float, dict]]:
    """Return [(rank_score, strict_score, district)] best-first, on normalized names.
    rank_score = WRatio; strict_score = token_sort_ratio (full-name agreement).
    Both are capped below auto when the two sides carry numbers that disagree
    (e.g. "palos 118" vs "north palos 117")."""
    norm = normalize(name)
    nums = numbers(norm)
    scored = []
    for c in candidates:
        c_norm = c.get("_norm") or normalize(c["district_name"])
        rank, strict = fuzz.WRatio(norm, c_norm), fuzz.token_sort_ratio(norm, c_norm)
        c_nums = numbers(c_norm)
        if nums and c_nums and not nums & c_nums:
            rank, strict = min(rank, AUTO_THRESHOLD - 1), min(strict, AUTO_THRESHOLD - 1)
        scored.append((rank, strict, c))
    scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
    return scored[:top_n]


def adjudicate(recipient: str, state: str, candidates: list[tuple[float, float, dict]]) -> dict | None:
    options = "\n".join(
        f"{i+1}. {c['district_name']} (county: {c.get('county_name') or 'unknown'}, "
        f"city: {c.get('city') or 'unknown'}, score {score:.0f})"
        for i, (score, _, c) in enumerate(candidates)
    )
    prompt = (
        f"A DOJ grant recipient named \"{recipient}\" in {state} needs to be matched to the "
        f"correct NCES school district record, if one of these candidates is actually it:\n\n"
        f"{options}\n\n"
        f"Set choice to the number of the matching candidate, or 0 if none of them is "
        f"actually the same entity as \"{recipient}\" (e.g. a city/county government, police "
        f"department, or private school is NOT the same entity as a public school district)."
    )
    choice = llm.generate_json(prompt, Adjudication, model=ADJUDICATION_MODEL).choice
    if 1 <= choice <= len(candidates):
        return candidates[choice - 1][2]
    return None


def main() -> None:
    districts_by_state = load_districts_by_state()

    with open(GRANTEES_CSV, newline="") as f:
        grantees = list(csv.DictReader(f))

    counts = {"auto": 0, "llm_accept": 0, "llm_reject": 0, "non_district": 0, "no_candidates": 0, "below_threshold": 0}
    matches, review_queue = [], []

    for g in grantees:
        candidates = districts_by_state.get(g["state"], [])
        if not candidates:
            counts["no_candidates"] += 1
            review_queue.append({**g, "reason": "no districts cached for state", "best_score": ""})
            continue

        if NON_DISTRICT_RE.search(g["recipient"]):
            counts["non_district"] += 1
            review_queue.append({**g, "reason": "non-district recipient", "best_score": ""})
            continue

        scored = best_candidates(g["recipient"], candidates)
        top_score, top_strict, top_match = scored[0]

        if top_score >= AUTO_THRESHOLD and top_strict >= AUTO_THRESHOLD:
            counts["auto"] += 1
            matches.append({**g, "matched_leaid": top_match["leaid"],
                             "matched_district_name": display_name(top_match["district_name"]),
                             "match_score": round(top_score, 1), "match_method": "auto"})
            continue

        if top_score >= REVIEW_THRESHOLD:
            chosen = adjudicate(g["recipient"], g["state"], scored)
            if chosen:
                counts["llm_accept"] += 1
                matches.append({**g, "matched_leaid": chosen["leaid"],
                                 "matched_district_name": display_name(chosen["district_name"]),
                                 "match_score": round(top_score, 1), "match_method": "llm"})
            else:
                counts["llm_reject"] += 1
                review_queue.append({**g, "reason": "llm rejected all candidates",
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
    matched = counts["auto"] + counts["llm_accept"]
    print(f"Matched {matched}/{total} ({matched/total:.1%})")
    print(f"  auto (>=90):          {counts['auto']}")
    print(f"  llm-accepted (70-90):    {counts['llm_accept']}")
    print(f"  llm-rejected (70-90):    {counts['llm_reject']}")
    print(f"  below threshold (<70):   {counts['below_threshold']}")
    print(f"  non-district recipient:  {counts['non_district']}")
    print(f"  no districts for state:  {counts['no_candidates']}")
    print(f"-> {MATCHES_CSV} ({len(matches)} rows)")
    print(f"-> {REVIEW_QUEUE_CSV} ({len(review_queue)} rows)")


if __name__ == "__main__":
    main()
