# Grant-to-Pipeline

Turns the DOJ COPS Office 2025 School Violence Prevention Program (SVPP) award
list into a scored, routed sales pipeline: parse the award PDF, match
recipients to NCES school districts, enrich top accounts with web-researched
signal, score and draft outreach, then push to HubSpot/Slack.

## Architecture

```
                 ┌──────────────────┐
                 │ cops.usdoj.gov    │
                 │ award_list.pdf    │
                 └─────────┬─────────┘
                           │ pdfplumber
                           ▼
                 ┌──────────────────┐        ┌───────────────────────┐
                 │ parse_awards.py  │───────▶│ data/grantees.csv     │
                 │ (211 rows,       │        │ state,recipient,      │
                 │  $74,785,459)    │        │ award_amount           │
                 └──────────────────┘        └───────────┬───────────┘
                                                           │
                 ┌──────────────────┐                     │
                 │ educationdata.   │                     │
                 │ urban.org API    │                     │
                 └─────────┬─────────┘                     │
                           │ requests (per-state, cached)   │
                           ▼                                 │
                 ┌──────────────────┐        ┌───────────────▼───────────┐
                 │ nces.py          │───────▶│ data/districts.csv        │
                 └──────────────────┘        │ (17,597 districts)        │
                                              └─────────────┬──────────────┘
                                                             │
                                              ┌──────────────▼──────────────┐
                                              │ match.py                    │
                                              │  core-name score per state  │
                                              │  >=90 auto / ties+70-90     │
                                              │  Claude / <70 review queue  │
                                              └───────┬──────────────┬───────┘
                                                      │              │
                                      data/matches.csv│              │data/review_queue.csv
                                                      ▼              ▼
                                        ┌──────────────────┐   (human review)
                                        │ enrich.py         │
                                        │  Claude + web      │
                                        │  search, top N      │
                                        │  accounts by $       │
                                        └─────────┬───────────┘
                                   data/enriched.csv, enrichment_log.csv
                                                  │
                                                  ▼
                                        ┌──────────────────┐
                                        │ score.py          │
                                        │ timing40+fit35+    │
                                        │ intent25, why_now,  │
                                        │ wedge, draft email  │
                                        └─────────┬───────────┘
                                             data/scored.csv
                                                  │
                                 ┌────────────────┼────────────────┐
                                 ▼                                 ▼
                       ┌──────────────────┐             ┌──────────────────┐
                       │ app.py (Streamlit)│             │ push.py           │
                       │ ranked table,      │────────────▶│ HubSpot upsert +  │
                       │ account drawer,     │  manual     │ task, Slack alert │
                       │ Push to HubSpot btn │  or batch   │ (score>=70)        │
                       └──────────────────┘             └──────────────────┘
```

## Live demo (`demo_server.py`)

A presenter-friendly web UI that runs the whole pipeline live and streams every step to
the browser: the award list filling in, entity resolution (with Claude's reasoning on the
ambiguous matches), Claude researching each top account on the web (search queries, result
domains and progress notes appear as they happen), scoring and routing, and first-touch
emails typing out. It ends on a ranked pipeline with HubSpot-ready exports.

```bash
pip install -r requirements.txt
export ANTHROPIC_API_KEY=...            # or put it in .env
python demo_server.py                   # open http://localhost:8000
```

`python demo_server.py` reloads on code changes and, on Ctrl+C or a reload, stops any run in
progress within a few seconds. (Plain `uvicorn demo_server:app` works too, but without
`--timeout-graceful-shutdown 3` it waits for an open browser tab's run to finish before exiting.)

| Stage | What the audience sees | Engine |
|---|---|---|
| Ingest awards | 211 DOJ SVPP awards stream into a table, $74.8M reconciled | `parse_awards.py` (cached CSV) |
| Reference data | 17,597 NCES districts joined (enrollment, schools, LEA ID) | `nces.py` (cached CSV) |
| Entity resolution | auto matches vs. Claude-resolved vs. review queue, each with a reason | `match.py` core-name scoring + `claude-haiku-5-5` structured output |
| Web research | per-account cards: live search queries, sources, extracted buyers / security stack / procurement / SVPP plan | `claude-sonnet-5-5` + `web_search_20260209` + strict `save_account_profile` tool |
| Find contacts | each buyer gets an email source label (District website / Apollo, verified / Guessed format) and the district main line | `contacts.py`: NCES phone → published emails → Apollo People Enrichment → email-format guess |
| Score & route | timing/fit/intent bar, tier, product wedge, owner (AE / partner / SDR) | `demo_engine.score_account` |
| Draft outreach | email streams in token by token, grounded in the research | `claude-sonnet-5-5`, effort `low` |
| CRM export | ranked table, **HubSpot companies CSV**, **contacts CSV**, copy-as-table, optional push | `demo_engine.company_row/contact_rows`, `push.py` |

**Controls:** *Accounts* (3/5/8/12) sets how many top accounts get researched (5 takes
~2-3 min and roughly $0.50-1.50 of API spend; the cost meter is live). *Replay* re-plays
the last live run event-for-event with no API calls -- the safety net for bad conference
Wi-Fi. Every live run is recorded to `data/runs/last_run.jsonl`; copy a good one to
`data/runs/sample_run.jsonl` and commit it so replay works on a fresh clone too.
*Stop* (or Esc) ends a run within about a second: open Claude streams are closed, and a
stopped run never replaces the last complete run that Replay plays. In the headless
`python demo_engine.py 5`, Ctrl+C does the same.

**New accounts** (toolbar switch, `N`): Run skips every district already in Past results and
researches the next ones by award size and enrollment. With it on, a run that is stopped or
fails after contacts were found saves those accounts to Past results as a "Stopped early" run.
*Start fresh* (in Past results) makes every district eligible again; nothing is deleted.

**Past results** (`H`): every finished run, saved in `data/runs/archive/` (kept off GitHub),
with each contact's district, name, title, email and its source, phone, district main line,
score, owner and award. Search, filter to contacts with email, download that run's HubSpot
CSVs, or replay it.

| Key | Action |
|---|---|
| `R` | Run the pipeline (or run again) |
| `Esc` | Stop the run |
| `1`–`4` | Awards / Matching / Research / Pipeline |
| `F` | Follow live on/off |
| `M` | Switch Live / Replay |
| `P` | Present mode (20% larger, for projectors) |
| `N` | New accounts on/off |
| `H` | Past results |
| `?` | Show the shortcut list |

**Getting it into HubSpot:** download both CSVs, then Contacts → Import → *Multiple files
with associations*, common column `Company Domain Name`. Standard columns auto-map; for the
custom ones (Grant Amount, Signal Score, Why Now, Product Wedge, Routed To, Outreach Draft)
pick *Create new property* once. With `HUBSPOT_TOKEN` set, *Push to HubSpot* upserts the
companies and creates follow-up tasks directly via `push.py`.

**Resilience:** research and drafting requests use server-side refusal fallbacks
(`server-side-fallback-2026-07-01`, `fallbacks: "default"`) and narrated progress updates
(`thinking-display-updates-2026-08-18`); if the API key's org rejects either beta, the engine
logs a warning and degrades to plain requests instead of failing on stage.

**Contact enrichment (`contacts.py`).** Emails come from these places, most trusted first:

| Step | Source | Cost | In the HubSpot `Email` column? |
|---|---|---|---|
| 1 | District main phone and address from the NCES directory, for every matched district | free | n/a (company `Phone Number`) |
| 2 | Emails and phones printed on the district's own staff/administration pages, read by Claude with `web_fetch` | Claude tokens | yes, `Email Source = District website` |
| 3 | Apollo People Enrichment for named buyers without an email (last name must match), or Apollo's title search at the district domain when no buyer was named | 1 Apollo credit per person found, capped by `APOLLO_MAX_CREDITS` (default 15) | yes, `Email Source = Apollo`, with Apollo's `Email Status` |
| 4 | Address built from the district's email format, learned from at least two published staff emails | free | **no**, goes in `Guessed Email` only |
| 5 | When a buyer still has no real email (or no buyer was named): the district's general inbox and phone from its own site, added as a separate "Main office" contact (HubSpot dedupes contacts on email, so it never overwrites a buyer) | Claude tokens | yes, `Email Source = District website (general inbox)`; not counted as a buyer in scoring |

Set `APOLLO_API_KEY` in `.env` to turn step 3 on; without it the stage still runs steps 1, 2
and 4. A rejected key or network failure logs a warning and the run continues without Apollo.
Apollo person-level phone numbers are asynchronous (delivered to a webhook) and are not
requested. *Verify on the first live run:* the Apollo REST details (base URL `api.apollo.io/api/v1`,
`x-api-key` header, JSON bodies, `person`/`people` response keys) come from Apollo's connector
definitions and prior knowledge, since Apollo's docs site wasn't reachable when this was built;
any unexpected response shape is logged in the Activity panel.

Tunables (env): `ENRICH_MODEL`, `DRAFT_MODEL`, `MATCH_ADJUDICATION_MODEL`,
`RESEARCH_WORKERS` (parallel accounts, default 3), `RESEARCH_MAX_SEARCHES` (per account,
default 6), `DEMO_SENDER_COMPANY` (name used in drafted emails), `APOLLO_API_KEY`,
`APOLLO_MAX_CREDITS` (per run, default 15).

## Pipeline stages

| Script | Input | Output | Notes |
|---|---|---|---|
| `parse_awards.py` | DOJ SVPP award PDF | `data/grantees.csv` | Reconstructs table rows from raw PDF character positions (pdfplumber's own text/word extraction mis-splits several words and floats some state labels off their row); asserts 211 rows / $74,785,459 |
| `nces.py` | `data/grantees.csv` | `data/districts.csv` | Pulls CCD directory per state from the Urban Institute Education Data API, cached once fetched |
| `match.py` | grantees + districts | `data/matches.csv`, `data/review_queue.csv` | Scores identity-bearing "core" names (strips School District / Unified / #12 / NCES ids); 176/211 auto-match. Near-ties, the 70-90 band, and city/county/police recipients go to Claude with a one-line reason |
| `enrich.py` | `data/matches.csv` | `data/enriched.csv`, `data/enrichment_log.csv` | Top N accounts by award size, Claude + server-side web search, strict JSON, confidence gating |
| `score.py` | `data/enriched.csv` | `data/scored.csv` | timing(40) + fit(35) + intent(25), why_now, product_wedge, draft email |
| `push.py` | `data/scored.csv`, `data/partners.csv` | HubSpot companies/tasks, Slack alerts | Routes enrollment>5000 to AE, else to the state's partner |
| `app.py` | `data/scored.csv` | Streamlit UI | Ranked table + account drawer + manual "Push to HubSpot" |

## LLM provider (`llm.py`)

`llm.py` is a small provider-agnostic wrapper that the rest of the pipeline can
call instead of hitting an SDK directly. Default provider is **Gemini**
(`google-genai`), selected via `LLM_PROVIDER` (default `gemini`; the only
provider implemented so far -- see "Swapping providers" below).

```python
import llm

text = llm.generate("one-line prompt")                    # LLM_MODEL_FAST by default
obj = llm.generate_json(prompt, MyPydanticModel)           # validated instance back
findings = llm.research("some topic")                      # {"text": ..., "sources": [url, ...]}
obj = llm.research_json(prompt, MyPydanticModel)            # research() then generate_json()
```

- **Models:** `LLM_MODEL_FAST` (default `gemini-3.5-flash-lite`) for `generate`/`generate_json`;
  `LLM_MODEL_SMART` (default `gemini-3.8-flash`, "most intelligent Flash model") for `research`.
  Both are free-tier for plain token generation as of this writing -- verify current
  model names/pricing at https://ai.google.dev/gemini-api/docs/pricing, they get renamed often.
- **Search grounding is not free-tier:** Gemini's `google_search` tool (used by `research`)
  requires a billing-enabled project; the free tier has no grounding access at all. Once
  billing is on, the first 5,000 search requests/month are free, then $14/1,000. Plain
  `generate`/`generate_json` calls stay free either way.
- **Schema + search don't combine:** passing `response_schema` and the `google_search` tool
  in the same Gemini call is rejected (400 INVALID_ARGUMENT). `research_json()` works around
  this by calling `research()` then feeding its text + sources into `generate_json()`.
- **Caching:** every call is cached to `data/cache/<hash>.json`, keyed on
  `(kind, model, prompt[, schema name])`, so re-running a script costs nothing on a cache hit.
- **Retry/rate limits:** 429s and 5xxs retry with exponential backoff (`tenacity`); every
  live call sleeps `LLM_SLEEP_SECONDS` (default 3s) afterward to stay under free-tier limits
  -- exact per-model RPM/TPM/RPD aren't published statically, check
  https://aistudio.google.com/rate-limit for your project.
- **Logging:** every call (hit or miss) appends a row to `data/llm_log.csv`: model, latency,
  input/output tokens, cache hit.

### Swapping providers

To add Claude (or another provider) later: implement a class with `generate`,
`generate_json`, and `research` methods matching `GeminiProvider`'s signatures in `llm.py`,
register it in the `PROVIDERS` dict, and set `LLM_PROVIDER=claude` (plus whatever key that
provider needs) in `.env`. The caching/retry/logging/rate-limit layer in the module-level
`generate`/`generate_json`/`research` functions is provider-independent and doesn't change.

### Testing

```bash
python3 test_llm.py
```

Runs one `generate`, one `generate_json` (tiny schema), and one `research` call (on "Terre
Haute Indiana school district safety") and prints the results plus sources.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in GEMINI_API_KEY, HUBSPOT_TOKEN, SLACK_WEBHOOK_URL
```

`match.py` and `enrich.py` currently call the Anthropic SDK directly (not yet routed through
`llm.py`) and separately need `ANTHROPIC_API_KEY` set in the environment to run.

Run the pipeline in order:

```bash
python3 parse_awards.py
python3 nces.py
python3 match.py
python3 enrich.py
python3 score.py
python3 push.py          # optional: pushes everything to HubSpot/Slack
streamlit run app.py      # browse + push individual accounts
```

`data/partners.csv` ships with a handful of sample state→partner mappings --
replace with your real partner roster before running `push.py`.

## Metrics (last run)

- **Parse:** 211 awards parsed, totaling $74,785,459 (matches the PDF's own summary page), across 37 states
- **NCES:** 17,597 districts cached across those 37 states
- Match rate, enrichment cost/latency, and score distribution populate once
  `match.py` / `enrich.py` / `score.py` are run end-to-end with API keys
  configured (see `data/review_queue.csv`, `data/enrichment_log.csv`,
  `data/scored.csv`).
