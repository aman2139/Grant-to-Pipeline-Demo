"""Pull school district directory data from the Urban Institute Education Data API
for every state that appears in data/grantees.csv, caching the result to
data/districts.csv.
"""
import csv
from pathlib import Path

import requests

DATA_DIR = Path(__file__).parent / "data"
GRANTEES_CSV = DATA_DIR / "grantees.csv"
DISTRICTS_CSV = DATA_DIR / "districts.csv"

API_BASE = "https://educationdata.urban.org/api/v1/school-districts/ccd/directory"
YEAR = 2024

STATE_FIPS = {
    "Alabama": 1, "Alaska": 2, "Arizona": 4, "Arkansas": 5, "California": 6,
    "Colorado": 8, "Connecticut": 9, "Delaware": 10, "District of Columbia": 11,
    "Florida": 12, "Georgia": 13, "Hawaii": 15, "Idaho": 16, "Illinois": 17,
    "Indiana": 18, "Iowa": 19, "Kansas": 20, "Kentucky": 21, "Louisiana": 22,
    "Maine": 23, "Maryland": 24, "Massachusetts": 25, "Michigan": 26,
    "Minnesota": 27, "Mississippi": 28, "Missouri": 29, "Montana": 30,
    "Nebraska": 31, "Nevada": 32, "New Hampshire": 33, "New Jersey": 34,
    "New Mexico": 35, "New York": 36, "North Carolina": 37, "North Dakota": 38,
    "Ohio": 39, "Oklahoma": 40, "Oregon": 41, "Pennsylvania": 42,
    "Rhode Island": 44, "South Carolina": 45, "South Dakota": 46,
    "Tennessee": 47, "Texas": 48, "Utah": 49, "Vermont": 50, "Virginia": 51,
    "Washington": 53, "West Virginia": 54, "Wisconsin": 55, "Wyoming": 56,
    "Puerto Rico": 72, "Guam": 66, "American Samoa": 60,
    "U.S. Virgin Islands": 78, "Virgin Islands": 78,
    "Northern Mariana Islands": 69,
}

FIELDS = ["leaid", "lea_name", "state_location", "fips", "county_name",
          "city_location", "enrollment", "number_of_schools"]


def states_in_grantees() -> set[str]:
    with open(GRANTEES_CSV, newline="") as f:
        return {row["state"] for row in csv.DictReader(f)}


def fetch_state(fips: int) -> list[dict]:
    url = f"{API_BASE}/{YEAR}/?fips={fips}"
    rows = []
    while url:
        resp = requests.get(url, timeout=60)
        resp.raise_for_status()
        payload = resp.json()
        rows.extend(payload["results"])
        url = payload.get("next")
    return rows


def cache_is_current() -> bool:
    """A cache written before phone/address were added is refetched once."""
    if not DISTRICTS_CSV.exists():
        return False
    with open(DISTRICTS_CSV, newline="") as f:
        return "phone" in (csv.DictReader(f).fieldnames or [])


def main() -> None:
    if cache_is_current():
        print(f"{DISTRICTS_CSV} already cached, skipping fetch")
        return

    states = states_in_grantees()
    unknown = states - STATE_FIPS.keys()
    if unknown:
        raise ValueError(f"no FIPS code for: {unknown}")

    all_rows = []
    for state in sorted(states):
        fips = STATE_FIPS[state]
        districts = fetch_state(fips)
        print(f"{state}: {len(districts)} districts")
        for d in districts:
            all_rows.append({
                "leaid": d["leaid"],
                "district_name": d["lea_name"],
                "state": state,
                "state_abbrev": d.get("state_location"),
                "county_name": d.get("county_name"),
                "city": d.get("city_location"),
                "enrollment": d.get("enrollment"),
                "number_of_schools": d.get("number_of_schools"),
                "phone": d.get("phone"),
                "street": d.get("street_location"),
                "zip": d.get("zip_location"),
            })

    DATA_DIR.mkdir(exist_ok=True)
    with open(DISTRICTS_CSV, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(all_rows[0].keys()))
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"Cached {len(all_rows)} districts across {len(states)} states -> {DISTRICTS_CSV}")


if __name__ == "__main__":
    main()
