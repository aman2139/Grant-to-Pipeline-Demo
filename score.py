"""Score enriched accounts: timing (40) + fit (35) + intent (25) = 0-100.

Also picks a why_now sentence, a product_wedge (Emergency Mgmt | Video | Access),
and drafts a short outreach email. Writes data/scored.csv.
"""
import csv
from pathlib import Path

DATA_DIR = Path(__file__).parent / "data"
ENRICHED_CSV = DATA_DIR / "enriched.csv"
DISTRICTS_CSV = DATA_DIR / "districts.csv"
SCORED_CSV = DATA_DIR / "scored.csv"

VIDEO_KW = ["camera", "video", "surveillance", "cctv"]
ACCESS_KW = ["access control", "badge", "door lock", "visitor management", "keyless"]
EMERGENCY_KW = ["emergency notification", "mass notification", "panic button",
                "reunification", "emergency management", "alert system"]


def load_enrollment() -> dict[str, int]:
    enrollment = {}
    if not DISTRICTS_CSV.exists():
        return enrollment
    with open(DISTRICTS_CSV, newline="") as f:
        for row in csv.DictReader(f):
            if row.get("enrollment"):
                try:
                    enrollment[row["leaid"]] = int(float(row["enrollment"]))
                except ValueError:
                    pass
    return enrollment


def score_timing(row: dict) -> tuple[float, list[str]]:
    reasons = []
    points = 0.0
    if row.get("rfps"):
        points += 20
        reasons.append("an open school-safety RFP")
    if row.get("incidents"):
        points += 20
        reasons.append("a recent safety incident")
    return min(points, 40), reasons


def score_fit(row: dict, enrollment: int | None) -> tuple[float, list[str]]:
    reasons = []
    points = 0.0
    amount = int(row["award_amount"])
    if amount >= 400_000:
        points += 20
        reasons.append(f"a ${amount:,} SVPP award")
    elif amount >= 150_000:
        points += 12
    else:
        points += 6

    if enrollment:
        if enrollment >= 5_000:
            points += 15
            reasons.append(f"{enrollment:,} enrolled students")
        elif enrollment >= 1_000:
            points += 9
        else:
            points += 4
    return min(points, 35), reasons


def score_intent(row: dict) -> tuple[float, list[str]]:
    reasons = []
    points = 0.0
    if row.get("safety_contact"):
        points += 10
        reasons.append(f"an identified safety contact ({row['safety_contact']})")
    if row.get("vendor_mentions"):
        points += 10
        reasons.append("existing security vendor relationships")
    try:
        confidence = float(row.get("confidence") or 0)
    except ValueError:
        confidence = 0.0
    points += confidence * 5
    return min(points, 25), reasons


def pick_product_wedge(row: dict) -> str:
    text = " ".join([row.get("vendor_mentions", ""), row.get("incidents", ""),
                      row.get("rfps", "")]).lower()
    has_video = any(kw in text for kw in VIDEO_KW)
    has_access = any(kw in text for kw in ACCESS_KW)
    has_emergency = any(kw in text for kw in EMERGENCY_KW)
    for covered, label in [(has_emergency, "Emergency Mgmt"), (has_video, "Video"), (has_access, "Access")]:
        if not covered:
            return label
    return "Emergency Mgmt"


def draft_email(row: dict, why_now: str, wedge: str) -> str:
    contact = row.get("safety_contact") or "there"
    district = row.get("matched_district_name") or row["recipient"]
    wedge_pitch = {
        "Emergency Mgmt": "a unified emergency communication and reunification platform",
        "Video": "modern, AI-assisted video surveillance coverage",
        "Access": "campus-wide access control and visitor management",
    }[wedge]
    return (
        f"Subject: Congrats on the SVPP award, {district}\n\n"
        f"Hi {contact},\n\n"
        f"Saw that {district} received a ${int(row['award_amount']):,} School Violence Prevention "
        f"Program grant{why_now}. A number of districts in similar positions have used SVPP funding "
        f"to stand up {wedge_pitch} -- happy to share how that's worked for comparable districts "
        f"if useful.\n\n"
        f"Worth a quick call this month?\n\n"
        f"Best,\n[Your name]"
    )


def main() -> None:
    enrollment_by_leaid = load_enrollment()

    with open(ENRICHED_CSV, newline="") as f:
        rows = list(csv.DictReader(f))

    scored = []
    for row in rows:
        enrollment = enrollment_by_leaid.get(row.get("matched_leaid"))
        timing_pts, timing_reasons = score_timing(row)
        fit_pts, fit_reasons = score_fit(row, enrollment)
        intent_pts, intent_reasons = score_intent(row)
        total = round(timing_pts + fit_pts + intent_pts, 1)

        all_reasons = timing_reasons + fit_reasons + intent_reasons
        why_now = (", driven by " + ", ".join(all_reasons)) if all_reasons else ""
        wedge = pick_product_wedge(row)
        email = draft_email(row, why_now, wedge)

        scored.append({
            **row,
            "enrollment": enrollment or "",
            "timing_score": round(timing_pts, 1),
            "fit_score": round(fit_pts, 1),
            "intent_score": round(intent_pts, 1),
            "total_score": total,
            "why_now": (f"{row.get('matched_district_name') or row['recipient']} is a strong "
                        f"outreach target now" + why_now + ".") if all_reasons else
                       (f"{row.get('matched_district_name') or row['recipient']} just received "
                        f"SVPP funding, making now a good time to reach out."),
            "product_wedge": wedge,
            "draft_email": email,
        })

    scored.sort(key=lambda r: r["total_score"], reverse=True)

    DATA_DIR.mkdir(exist_ok=True)
    with open(SCORED_CSV, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(scored[0].keys()))
        writer.writeheader()
        writer.writerows(scored)

    print(f"Scored {len(scored)} accounts -> {SCORED_CSV}")
    for r in scored[:5]:
        print(f"  {r['total_score']:>5} | {r.get('matched_district_name') or r['recipient']} "
              f"({r['state']}) | wedge={r['product_wedge']}")


if __name__ == "__main__":
    main()
