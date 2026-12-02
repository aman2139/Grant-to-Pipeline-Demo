"""Contact enrichment: published contacts first, Apollo for the gaps, guessed emails last.

Order of trust, highest first. Each contact ends up with an `email_source`:
    website   published on the district's own site (found by Claude, source URL kept)
    apollo    returned by Apollo People Enrichment, with Apollo's `email_status`
    guessed   built from the district's email format; never written to the Email column

Apollo usage (REST, key from APOLLO_API_KEY):
    POST /api/v1/people/match           1 credit per person found, 0 if not found
    POST /api/v1/mixed_people/api_search  finds people at a domain by title; no emails
Person-level phone numbers are asynchronous in Apollo (delivered to a webhook), so this
module does not request them; phones come from the district main line (NCES) and from
numbers published on district pages.

Verify on the first live run (could not be checked against Apollo's docs from the build
environment): the base URL, the `x-api-key` header, JSON bodies on both POST endpoints,
and the response keys `person` / `people`. Unexpected responses are logged, not fatal.
"""
from __future__ import annotations

import os
import re
import time
import unicodedata
from collections import Counter

import requests

APOLLO_BASE = os.environ.get("APOLLO_BASE_URL", "https://api.apollo.io/api/v1")
APOLLO_MAX_CREDITS = int(os.environ.get("APOLLO_MAX_CREDITS", "15"))

# Who buys school-safety technology in a district, in rough priority order.
BUYER_TITLES = [
    "superintendent", "assistant superintendent", "director of safety",
    "director of security", "safety and security coordinator", "chief of police",
    "director of operations", "director of facilities", "director of technology",
    "chief technology officer",
]


class ApolloError(RuntimeError):
    pass


class Apollo:
    """Minimal synchronous Apollo client with a per-run credit ceiling."""

    def __init__(self, api_key: str, max_credits: int = APOLLO_MAX_CREDITS, log=None):
        self.api_key = api_key
        self.max_credits = max_credits
        self.credits_used = 0
        self.log = log or (lambda msg, level="info": None)
        self.session = requests.Session()

    @property
    def budget_left(self) -> int:
        return max(0, self.max_credits - self.credits_used)

    def _post(self, path: str, payload: dict) -> dict:
        headers = {"x-api-key": self.api_key, "Content-Type": "application/json",
                   "Cache-Control": "no-cache"}
        for attempt in range(3):
            resp = self.session.post(f"{APOLLO_BASE}{path}", json=payload, headers=headers, timeout=30)
            if resp.status_code == 429 and attempt < 2:
                time.sleep(min(float(resp.headers.get("retry-after", 5) or 5), 20))
                continue
            if resp.status_code in (401, 403):
                raise ApolloError(f"Apollo rejected the API key or plan for {path} ({resp.status_code})")
            if resp.status_code == 422:      # Apollo's "not enough info to match"
                return {}
            if resp.status_code >= 400:
                raise ApolloError(f"Apollo {path} returned {resp.status_code}: {resp.text[:160]}")
            try:
                return resp.json()
            except ValueError:
                raise ApolloError(f"Apollo {path} returned non-JSON")
        raise ApolloError(f"Apollo {path} kept rate-limiting")

    def match(self, **fields) -> dict | None:
        """People Enrichment. Returns the person dict, or None (no match / out of budget)."""
        if self.budget_left <= 0:
            return None
        payload = {k: v for k, v in fields.items() if v}
        payload["reveal_personal_emails"] = False   # work emails only
        data = self._post("/people/match", payload)
        if data and "person" not in data:
            self.log(f"Apollo match: unexpected response keys {sorted(data)[:6]}", "warn")
        person = (data or {}).get("person")
        if person:
            self.credits_used += 1
        return person

    def search(self, domain: str, titles: list[str], per_page: int = 5) -> list[dict]:
        """People API Search at one organization domain. Returns people without emails."""
        data = self._post("/mixed_people/api_search", {
            "q_organization_domains_list": [domain], "person_titles": titles,
            "per_page": per_page, "page": 1,
        })
        if data and "people" not in data:
            self.log(f"Apollo search: unexpected response keys {sorted(data)[:6]}", "warn")
        return list((data or {}).get("people") or [])


def apollo_from_env(log=None) -> Apollo | None:
    key = (os.environ.get("APOLLO_API_KEY") or "").strip().strip("'\"")
    if not key:
        return None
    if not key.isascii() or any(ch.isspace() for ch in key):
        # e.g. a key copied from a truncated display ("abc…"); HTTP headers can't carry it
        if log:
            log("APOLLO_API_KEY in .env contains a space or a non-standard character such as '…'. "
                "It was probably copied shortened. Copy the full key from Apollo again. "
                "Continuing without Apollo.", "warn")
        return None
    return Apollo(key, log=log)


# --------------------------------------------------------------------------- email format guessing

def _ascii(s: str) -> str:
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()


def _name_parts(name: str) -> tuple[str, str] | None:
    name = re.sub(r"\b(dr|mr|mrs|ms|jr|sr|ii|iii|phd|ed\.?d)\b\.?", " ", _ascii(name))
    parts = [p for p in re.split(r"[^a-z']+", name) if p]
    if len(parts) < 2:
        return None
    return parts[0].replace("'", ""), parts[-1].replace("'", "")


PATTERNS = {
    "first.last": lambda f, l: f"{f}.{l}",
    "flast": lambda f, l: f"{f[0]}{l}",
    "firstlast": lambda f, l: f"{f}{l}",
    "first_last": lambda f, l: f"{f}_{l}",
    "f.last": lambda f, l: f"{f[0]}.{l}",
    "firstl": lambda f, l: f"{f}{l[0]}",
    "lastf": lambda f, l: f"{l}{f[0]}",
    "last.first": lambda f, l: f"{l}.{f}",
    "first": lambda f, l: f,
    "last": lambda f, l: l,
}


def infer_pattern(examples: list[tuple[str, str]], domain: str) -> str | None:
    """Most common local-part pattern among published (name, email) pairs on `domain`.
    Needs two agreeing examples, so one odd address can't set the format."""
    votes: Counter = Counter()
    for name, email in examples:
        if not email or "@" not in email:
            continue
        local, _, host = email.lower().partition("@")
        if not (host == domain or host.endswith("." + domain)):
            continue
        parts = _name_parts(name)
        if not parts:
            continue
        for pat, fn in PATTERNS.items():
            if fn(*parts) == local:
                votes[pat] += 1
    if not votes:
        return None
    pat, n = votes.most_common(1)[0]
    return pat if n >= 2 else None


def guess_email(pattern: str, name: str, domain: str) -> str | None:
    parts = _name_parts(name)
    return f"{PATTERNS[pattern](*parts)}@{domain}" if parts and pattern in PATTERNS else None


# --------------------------------------------------------------------------- per-account enrichment

def _apollo_contact(person: dict, fallback_title: str = "") -> dict:
    name = person.get("name") or " ".join(x for x in (person.get("first_name"), person.get("last_name")) if x)
    email = person.get("email") or None
    status = (person.get("email_status") or "").lower() or None
    if status == "unavailable" or (email and "email_not_unlocked" in email):
        email = None
    return {
        "name": name, "title": person.get("title") or fallback_title, "email": email,
        "phone": None, "source_url": person.get("linkedin_url") or "",
        "linkedin_url": person.get("linkedin_url") or None,
        "email_source": "apollo" if email else None,
        "email_status": status if email else "none",
    }


def enrich_account(acct: dict, apollo: Apollo | None, log) -> dict:
    """Mutates acct['profile']['contacts'] in place; returns a summary for the UI."""
    profile = acct.get("profile") or {}
    domain = (profile.get("website_domain") or "").lower() or None
    org = acct.get("district_name") or acct["display_name"]
    contacts: list[dict] = profile.get("contacts") or []

    # 1. published contacts keep their email and are marked as such
    for c in contacts:
        c.setdefault("linkedin_url", None)
        if c.get("email"):
            c["email_source"], c["email_status"] = "website", "published"
        else:
            c["email_source"], c["email_status"] = None, "none"

    apollo_credits_before = apollo.credits_used if apollo else 0
    if apollo:
        # 2. Apollo fills missing emails for buyers Claude already named
        for c in contacts:
            if c.get("email") or not apollo.budget_left:
                continue
            person = apollo.match(name=(c.get("name") or ""), domain=domain, organization_name=org)
            if person:
                found = _apollo_contact(person, c.get("title", ""))
                asked, got = _name_parts((c.get("name") or "")), _name_parts(found["name"] or "")
                if not (asked and got and asked[1] == got[1]):
                    log(f"Apollo returned a different person for {c.get('name')}; not used")
                    continue
                if found["email"]:
                    c.update(email=found["email"], email_source="apollo", email_status=found["email_status"])
                c["linkedin_url"] = c.get("linkedin_url") or found["linkedin_url"]
        # 3. no named buyers: ask Apollo who holds a buyer title at this domain
        if not contacts and domain and apollo.budget_left:
            people = apollo.search(domain, BUYER_TITLES, per_page=5)
            for p in people[:2]:
                if not apollo.budget_left:
                    break
                person = apollo.match(id=p.get("id")) if p.get("id") else None
                if person:
                    contacts.append(_apollo_contact(person, p.get("title", "")))
            if people:
                log(f"Apollo found {len(people)} {'person' if len(people) == 1 else 'people'} with buyer titles at {domain}")

    # 4. guessed emails from the district's own format, kept out of the Email column
    examples = [((c.get("name") or ""), c["email"]) for c in contacts if c.get("email_source") == "website"]
    examples += [(e.get("name", ""), e.get("email", "")) for e in profile.get("staff_email_examples") or []]
    pattern = infer_pattern(examples, domain) if domain else None
    for c in contacts:
        c["guessed_email"] = None
        if not c.get("email") and pattern:
            c["guessed_email"] = guess_email(pattern, (c.get("name") or ""), domain)
            c["email_status"] = "guessed" if c["guessed_email"] else c["email_status"]

    # 5. a buyer still has no real email (or none were named): add the district's general
    #    inbox as its own "Main office" contact, so every account has someone to email.
    #    It is a separate row because HubSpot dedupes contacts on email.
    general = _general_contact(acct, profile, contacts)
    if general and (not contacts or any(not c.get("email") for c in contacts)):
        contacts.append(general)

    buyers = [c for c in contacts if not c.get("is_general")]
    profile["contacts"] = contacts
    profile["email_pattern"] = pattern
    return {
        "buyers": len(buyers),
        "website": sum(c.get("email_source") == "website" for c in buyers),
        "apollo": sum(c.get("email_source") == "apollo" for c in buyers),
        "guessed": sum(bool(c.get("guessed_email")) for c in buyers),
        "with_email": sum(bool(c.get("email")) for c in buyers),
        "general": int(any(c.get("is_general") for c in contacts)),
        "credits": (apollo.credits_used - apollo_credits_before) if apollo else 0,
        "pattern": pattern,
    }


def _general_contact(acct: dict, profile: dict, contacts: list[dict]) -> dict | None:
    g = profile.get("general_contact") or {}
    email = (g.get("email") or "").strip() or None
    if email and any((c.get("email") or "").lower() == email.lower() for c in contacts):
        email = None                      # already a named buyer's address
    phone = (g.get("phone") or "").strip() or acct.get("district_phone")
    if not email and not phone:
        return None
    return {
        "name": "Main office", "title": "District general contact", "email": email, "phone": phone,
        "source_url": g.get("source_url") or "", "linkedin_url": None, "guessed_email": None,
        "email_source": "general" if email else None,
        "email_status": "published" if email else "none", "is_general": True,
    }
