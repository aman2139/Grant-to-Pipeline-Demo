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
