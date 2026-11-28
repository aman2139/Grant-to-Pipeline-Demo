"""Push scored accounts to HubSpot and alert Slack on high-signal accounts.

Creates custom company properties if missing, upserts a company per account,
creates a follow-up task, and posts to Slack for score >= 70. Routes accounts
with enrollment > 5000 to an AE; everyone else to the partner on file for
their state in data/partners.csv (falls back to "Unassigned").
"""
import csv
import os
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

DATA_DIR = Path(__file__).parent / "data"
SCORED_CSV = DATA_DIR / "scored.csv"
PARTNERS_CSV = DATA_DIR / "partners.csv"

HUBSPOT_TOKEN = os.environ["HUBSPOT_PRIVATE_APP_TOKEN"]
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL")
SLACK_ALERT_THRESHOLD = 70
AE_ENROLLMENT_THRESHOLD = 5000

HUBSPOT_BASE = "https://api.hubapi.com"
HEADERS = {"Authorization": f"Bearer {HUBSPOT_TOKEN}", "Content-Type": "application/json"}

CUSTOM_PROPERTIES = [
    {"name": "grant_amount", "label": "Grant Amount", "type": "number", "fieldType": "number",
     "groupName": "companyinformation"},
    {"name": "grant_program", "label": "Grant Program", "type": "string", "fieldType": "text",
     "groupName": "companyinformation"},
    {"name": "signal_score", "label": "Signal Score", "type": "number", "fieldType": "number",
     "groupName": "companyinformation"},
    {"name": "why_now", "label": "Why Now", "type": "string", "fieldType": "textarea",
     "groupName": "companyinformation"},
    {"name": "routed_to", "label": "Routed To", "type": "string", "fieldType": "text",
     "groupName": "companyinformation"},
]


def ensure_custom_properties() -> None:
    for prop in CUSTOM_PROPERTIES:
        resp = requests.post(f"{HUBSPOT_BASE}/crm/v3/properties/companies",
                              headers=HEADERS, json=prop, timeout=30)
        if resp.status_code not in (200, 201, 409):
            resp.raise_for_status()


def load_partners() -> dict[str, dict]:
    if not PARTNERS_CSV.exists():
        return {}
    with open(PARTNERS_CSV, newline="") as f:
        return {row["state"]: row for row in csv.DictReader(f)}


def route(row: dict, partners: dict[str, dict]) -> str:
    enrollment = row.get("enrollment")
    if enrollment and str(enrollment).strip():
        try:
            if float(enrollment) > AE_ENROLLMENT_THRESHOLD:
                return "AE"
        except ValueError:
            pass
    partner = partners.get(row["state"])
    return partner["partner_name"] if partner else "Unassigned"


def find_company(name: str) -> str | None:
    resp = requests.post(
        f"{HUBSPOT_BASE}/crm/v3/objects/companies/search",
        headers=HEADERS,
        json={"filterGroups": [{"filters": [
            {"propertyName": "name", "operator": "EQ", "value": name}]}], "limit": 1},
        timeout=30,
    )
    resp.raise_for_status()
    results = resp.json().get("results", [])
    return results[0]["id"] if results else None


def upsert_company(row: dict, routed_to: str) -> str:
    name = row.get("matched_district_name") or row["recipient"]
    properties = {
        "name": name,
        "state": row["state"],
        "grant_amount": row["award_amount"],
        "grant_program": "SVPP",
        "signal_score": row["total_score"],
        "why_now": row["why_now"],
        "routed_to": routed_to,
    }
    existing_id = find_company(name)
    if existing_id:
        resp = requests.patch(f"{HUBSPOT_BASE}/crm/v3/objects/companies/{existing_id}",
                               headers=HEADERS, json={"properties": properties}, timeout=30)
        resp.raise_for_status()
        return existing_id
    resp = requests.post(f"{HUBSPOT_BASE}/crm/v3/objects/companies",
                          headers=HEADERS, json={"properties": properties}, timeout=30)
    resp.raise_for_status()
    return resp.json()["id"]


def create_followup_task(company_id: str, row: dict, routed_to: str) -> None:
    name = row.get("matched_district_name") or row["recipient"]
    resp = requests.post(
        f"{HUBSPOT_BASE}/crm/v3/objects/tasks",
        headers=HEADERS,
        json={"properties": {
            "hs_task_subject": f"Follow up: {name} (SVPP, score {row['total_score']}, -> {routed_to})",
            "hs_task_body": row["draft_email"],
            "hs_task_status": "NOT_STARTED",
            "hs_task_priority": "HIGH" if float(row["total_score"]) >= SLACK_ALERT_THRESHOLD else "MEDIUM",
        }},
        timeout=30,
    )
    resp.raise_for_status()
    task_id = resp.json()["id"]
    requests.put(
        f"{HUBSPOT_BASE}/crm/v3/objects/tasks/{task_id}/associations/companies/{company_id}/task_to_company",
        headers=HEADERS, timeout=30,
    )


def alert_slack(row: dict, routed_to: str) -> None:
    if not SLACK_WEBHOOK_URL:
        return
    name = row.get("matched_district_name") or row["recipient"]
    text = (f":rotating_light: High-signal SVPP account: *{name}* ({row['state']}) "
            f"-- score {row['total_score']}, routed to *{routed_to}*\n{row['why_now']}")
    requests.post(SLACK_WEBHOOK_URL, json={"text": text}, timeout=15)


def main() -> None:
    ensure_custom_properties()
    partners = load_partners()

    with open(SCORED_CSV, newline="") as f:
        rows = list(csv.DictReader(f))

    for row in rows:
        routed_to = route(row, partners)
        company_id = upsert_company(row, routed_to)
        create_followup_task(company_id, row, routed_to)
        if float(row["total_score"]) >= SLACK_ALERT_THRESHOLD:
            alert_slack(row, routed_to)
        print(f"Pushed {row.get('matched_district_name') or row['recipient']} "
              f"(score {row['total_score']}) -> {routed_to}")

    print(f"\nDone: {len(rows)} companies upserted")


if __name__ == "__main__":
    main()
