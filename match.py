"""Fuzzy-match SVPP grantees to NCES school districts by name + state.

Score >= 90: auto-accepted.
70 <= score < 90: sent to Claude for adjudication (accept / reject).
score < 70, no candidates, or Claude-rejected: written to data/review_queue.csv.
"""
import csv
import os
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


def best_candidates(name: str, candidates: list[dict], top_n: int = 3) -> list[tuple[float, dict]]:
    scored = [(fuzz.WRatio(name, c["district_name"]), c) for c in candidates]
    scored.sort(key=lambda x: x[0], reverse=True)
    return scored[:top_n]


def adjudicate_with_claude(client, recipient: str, state: str, candidates: list[tuple[float, dict]]) -> dict | None:
    options = "\n".join(
        f"{i+1}. {c['district_name']} (county: {c.get('county_name', 'unknown')}, score {score:.0f})"
        for i, (score, c) in enumerate(candidates)
    )
    prompt = (
        f"A DOJ grant recipient named \"{recipient}\" in {state} needs to be matched to the "
        f"correct NCES school district record, if one of these candidates is actually it:\n\n"
        f"{options}\n\n"
        f"Reply with ONLY a single digit: the number of the matching candidate, "
        f"or 0 if none of them is actually the same entity as \"{recipient}\"."
    )
    resp = client.messages.create(
        model=ADJUDICATION_MODEL,
        max_tokens=8,
        messages=[{"role": "user", "content": prompt}],
    )
    text = resp.content[0].text.strip()
    try:
        choice = int("".join(ch for ch in text if ch.isdigit())[:1] or "0")
    except ValueError:
        choice = 0
    if 1 <= choice <= len(candidates):
        return candidates[choice - 1][1]
    return None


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

        if top_score >= AUTO_THRESHOLD:
            counts["auto"] += 1
            matches.append({**g, "matched_leaid": top_match["leaid"],
                             "matched_district_name": top_match["district_name"],
                             "match_score": round(top_score, 1), "match_method": "auto"})
            continue

        if top_score >= REVIEW_THRESHOLD:
            if client is None:
                import anthropic
                client = anthropic.Anthropic()
            chosen = adjudicate_with_claude(client, g["recipient"], g["state"], scored)
            if chosen:
                counts["claude_accept"] += 1
                matches.append({**g, "matched_leaid": chosen["leaid"],
                                 "matched_district_name": chosen["district_name"],
                                 "match_score": round(top_score, 1), "match_method": "claude"})
            else:
                counts["claude_reject"] += 1
                review_queue.append({**g, "reason": "claude rejected all candidates",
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
    print(f"  auto (>=90):          {counts['auto']}")
    print(f"  claude-accepted (70-90): {counts['claude_accept']}")
    print(f"  claude-rejected (70-90): {counts['claude_reject']}")
    print(f"  below threshold (<70):   {counts['below_threshold']}")
    print(f"  no districts for state:  {counts['no_candidates']}")
    print(f"-> {MATCHES_CSV} ({len(matches)} rows)")
    print(f"-> {REVIEW_QUEUE_CSV} ({len(review_queue)} rows)")


if __name__ == "__main__":
    main()
