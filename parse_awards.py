"""Parse the DOJ COPS SVPP award list PDF into data/grantees.csv."""
import csv
import re
from collections import defaultdict
from pathlib import Path

import pdfplumber
import requests

PDF_URL = "https://cops.usdoj.gov/pdf/2025AwardDocs/svpp/award_list.pdf"
DATA_DIR = Path(__file__).parent / "data"
PDF_PATH = DATA_DIR / "award_list.pdf"
CSV_PATH = DATA_DIR / "grantees.csv"

EXPECTED_ROWS = 211
EXPECTED_TOTAL = 74_785_459

STATES = [
    "Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado", "Connecticut",
    "Delaware", "Florida", "Georgia", "Hawaii", "Idaho", "Illinois", "Indiana", "Iowa",
    "Kansas", "Kentucky", "Louisiana", "Maine", "Maryland", "Massachusetts", "Michigan",
    "Minnesota", "Mississippi", "Missouri", "Montana", "Nebraska", "Nevada",
    "New Hampshire", "New Jersey", "New Mexico", "New York", "North Carolina",
    "North Dakota", "Ohio", "Oklahoma", "Oregon", "Pennsylvania", "Rhode Island",
    "South Carolina", "South Dakota", "Tennessee", "Texas", "Utah", "Vermont",
    "Virginia", "Washington", "West Virginia", "Wisconsin", "Wyoming",
    "District of Columbia", "Puerto Rico", "Guam", "American Samoa",
    "U.S. Virgin Islands", "Virgin Islands", "Northern Mariana Islands",
]
STATES_SET = set(STATES)
STATES_SORTED = sorted(STATES, key=len, reverse=True)

AMOUNT_RE = re.compile(r"\$[\d,]+")
# Lines that are pure wrap-continuations attaching to a row that's already open
# (a bare boilerplate suffix word, a bare number/code, or empty).
FRAGMENT_RE = re.compile(
    r"^(District(\s*#?\w*)?|Inc\.?|School(\s*District)?|Corporation|Foundation|Education|\d+)?$"
)
# State-sized rowspan gap: a bare state label genuinely ahead of its own group.
STATE_GAP_THRESHOLD = 3.0


def download_pdf() -> None:
    DATA_DIR.mkdir(exist_ok=True)
    if PDF_PATH.exists():
        return
    resp = requests.get(PDF_URL, timeout=60)
    resp.raise_for_status()
    PDF_PATH.write_bytes(resp.content)


def reconstruct_lines(page) -> list[tuple[str, float]]:
    """Group chars into visual lines by rounded baseline, concatenated in x-order.

    Rounding to the nearest point (rather than clustering with a tolerance) avoids
    merging unrelated same-row text runs whose baselines differ by a hair, which is
    what causes spurious mid-word splits in this PDF's font.
    """
    buckets = defaultdict(list)
    for c in page.chars:
        buckets[round(c["top"])].append(c)
    out = []
    for top in sorted(buckets):
        row = sorted(buckets[top], key=lambda c: c["x0"])
        text = "".join(c["text"] for c in row).strip()
        if text:
            real_top = sum(c["top"] for c in row) / len(row)
            out.append((text, real_top))
    return out


def clean_lines() -> list[tuple[str, float]]:
    lines = []
    with pdfplumber.open(PDF_PATH) as pdf:
        for page in pdf.pages:
            lines.extend(reconstruct_lines(page))
    skip_prefixes = ("2025 COPS Office", "State or Territory", "Page ",
                      "TOTAL NUMBER", "TOTAL FUNDING")
    return [(l, t) for l, t in lines if not l.startswith(skip_prefixes)]


def match_state_prefix(name_part: str) -> tuple[str | None, str]:
    """Split a leading state name off a row's text, if present.

    Skips a match like "Washington County ..." -- that's a county named after a
    state, not a new state-column label (the real Washington-state rows in this
    PDF are "Washington Castle Rock ..." / "Washington Nespelem ...").
    """
    for state in STATES_SORTED:
        if name_part == state:
            return state, ""
        if name_part.startswith(state + " "):
            remainder = name_part[len(state):].strip()
            if remainder.startswith("County "):
                continue
            return state, remainder
    return None, name_part


def parse_rows() -> list[dict]:
    lines = clean_lines()
    current_state = None
    rows: list[dict] = []
    pending_prefix = ""

    for idx, (text, top) in enumerate(lines):
        amt = AMOUNT_RE.search(text)

        if not amt:
            stripped = text.strip()
            if stripped in STATES_SET:
                # The state cell for a rowspan is sometimes rendered a line below
                # its first recipient (an artifact of the source table layout).
                # A tiny vertical gap to the previous line means they're really
                # the same physical row, split only by float-rounding -- retroactively
                # relabel that pending row. A normal gap means this label genuinely
                # precedes its own group, so just carry it forward as usual.
                gap_prev = top - lines[idx - 1][1] if idx > 0 else 999
                if rows and gap_prev < STATE_GAP_THRESHOLD:
                    rows[-1]["state"] = stripped
                current_state = stripped
                continue

            # Wrapped name fragment with no $ of its own. Look at what follows:
            # if the next line's name-part (before its $) is itself just a bare
            # trailing fragment, this line is the START of that split row's name
            # (e.g. "Stockton Community Unit School" / "District 206 $366,636").
            # Otherwise the next line is a complete, independent row, so this
            # fragment is the tail of the row already open (e.g. "Inc.",
            # "School District", "213").
            next_text = lines[idx + 1][0] if idx + 1 < len(lines) else ""
            next_amt = AMOUNT_RE.search(next_text)
            next_name = next_text[:next_amt.start()].strip() if next_amt else None
            if next_name is not None and FRAGMENT_RE.match(next_name):
                pending_prefix = (pending_prefix + " " + stripped).strip()
            elif rows:
                rows[-1]["name"] = (rows[-1]["name"] + " " + stripped).strip()
            continue

        name_part = text[:amt.start()].strip()
        amount = int(amt.group(0).replace("$", "").replace(",", ""))
        if pending_prefix:
            name_part = (pending_prefix + " " + name_part).strip()
            pending_prefix = ""

        matched, name_part = match_state_prefix(name_part)
        if matched:
            current_state = matched
            rows.append({"state": matched, "name": name_part, "amount": amount})
        else:
            rows.append({"state": current_state, "name": name_part, "amount": amount})

    for r in rows:
        r["name"] = re.sub(r"\s+", " ", r["name"]).strip().replace("’", "'")
    return rows


def main() -> None:
    download_pdf()
    rows = parse_rows()

    assert len(rows) == EXPECTED_ROWS, f"expected {EXPECTED_ROWS} rows, got {len(rows)}"
    total = sum(r["amount"] for r in rows)
    assert total == EXPECTED_TOTAL, f"expected total ${EXPECTED_TOTAL:,}, got ${total:,}"
    assert all(r["state"] and r["name"] for r in rows), "row with missing state or name"

    DATA_DIR.mkdir(exist_ok=True)
    with open(CSV_PATH, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["state", "recipient", "award_amount"])
        for r in rows:
            writer.writerow([r["state"], r["name"], r["amount"]])

    print(f"Parsed {len(rows)} awards totaling ${total:,} -> {CSV_PATH}")


if __name__ == "__main__":
    main()
