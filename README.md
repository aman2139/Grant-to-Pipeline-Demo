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
                                              │  rapidfuzz name+state       │
                                              │  >=90 auto / 70-90 Claude /  │
                                              │  <70 review queue           │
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

## Pipeline stages

| Script | Input | Output | Notes |
|---|---|---|---|
| `parse_awards.py` | DOJ SVPP award PDF | `data/grantees.csv` | Reconstructs table rows from raw PDF character positions (pdfplumber's own text/word extraction mis-splits several words and floats some state labels off their row); asserts 211 rows / $74,785,459 |
| `nces.py` | `data/grantees.csv` | `data/districts.csv` | Pulls CCD directory per state from the Urban Institute Education Data API, cached once fetched |
| `match.py` | grantees + districts | `data/matches.csv`, `data/review_queue.csv` | rapidfuzz name+state match; 70-90 band adjudicated by Claude |
| `enrich.py` | `data/matches.csv` | `data/enriched.csv`, `data/enrichment_log.csv` | Top N accounts by award size, Claude + server-side web search, strict JSON, confidence gating |
| `score.py` | `data/enriched.csv` | `data/scored.csv` | timing(40) + fit(35) + intent(25), why_now, product_wedge, draft email |
| `push.py` | `data/scored.csv`, `data/partners.csv` | HubSpot companies/tasks, Slack alerts | Routes enrollment>5000 to AE, else to the state's partner |
| `app.py` | `data/scored.csv` | Streamlit UI | Ranked table + account drawer + manual "Push to HubSpot" |

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in ANTHROPIC_API_KEY, HUBSPOT_PRIVATE_APP_TOKEN, SLACK_WEBHOOK_URL
```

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
