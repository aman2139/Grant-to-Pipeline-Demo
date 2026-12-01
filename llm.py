"""Provider-agnostic LLM wrapper used across the pipeline.

Default provider is Gemini. Switch providers via LLM_PROVIDER (only "gemini" is
implemented today; a "claude" provider can be added later by implementing the
same three methods and registering it in PROVIDERS).

Public API:
    generate(prompt, model=None) -> str
    generate_json(prompt, schema, model=None) -> pydantic model instance
    research(prompt, model=None) -> {"text": str, "sources": [url, ...]}
    research_json(prompt, schema, model=None) -> pydantic model instance
        (research() + generate_json() in two steps -- Gemini rejects
        response_schema and the google_search tool in the same call)

Every live (non-cached) call is cached to disk under data/cache/, retried with
exponential backoff on 429/5xx, rate-limited by a configurable sleep, and
logged to data/llm_log.csv.
"""
import csv
import hashlib
import json
import os
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Type, TypeVar

from dotenv import load_dotenv
from pydantic import BaseModel
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential

load_dotenv()

DATA_DIR = Path(__file__).parent / "data"
CACHE_DIR = DATA_DIR / "cache"
LOG_CSV = DATA_DIR / "llm_log.csv"

LLM_PROVIDER = os.environ.get("LLM_PROVIDER", "gemini")
FAST_MODEL_DEFAULT = os.environ.get("LLM_MODEL_FAST", "gemini-3.5-flash-lite")
SMART_MODEL_DEFAULT = os.environ.get("LLM_MODEL_SMART", "gemini-3.8-flash")
SLEEP_SECONDS = float(os.environ.get("LLM_SLEEP_SECONDS", "3"))
TIMEOUT_SECONDS = float(os.environ.get("LLM_TIMEOUT_SECONDS", "90"))

T = TypeVar("T", bound=BaseModel)


def _is_retryable(exc: BaseException) -> bool:
    code = getattr(exc, "code", None)
    return isinstance(code, int) and (code == 429 or code >= 500)


def _retrying():
    return retry(
        retry=retry_if_exception(_is_retryable),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(5),
        reraise=True,
    )


def _cache_key(kind: str, model: str, prompt: str, extra: str = "") -> str:
    raw = f"{kind}:{model}:{extra}:{prompt}".encode()
    return hashlib.sha256(raw).hexdigest()


def _cache_get(key: str) -> dict | None:
    path = CACHE_DIR / f"{key}.json"
    if path.exists():
        return json.loads(path.read_text())
    return None


def _cache_set(key: str, data: dict) -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    (CACHE_DIR / f"{key}.json").write_text(json.dumps(data))


_trackers: list[list[dict]] = []


@contextmanager
def track():
    """Collect every call made inside the block, e.g. for per-item cost logging:

        with llm.track() as calls:
            llm.research(...)
        sum(c["input_tokens"] for c in calls)

    Each entry: {kind, model, latency_ms, input_tokens, output_tokens, cache_hit}.
    """
    calls: list[dict] = []
    _trackers.append(calls)
    try:
        yield calls
    finally:
        _trackers.remove(calls)


def _log_call(kind: str, model: str, latency_ms: float, input_tokens: int,
              output_tokens: int, cache_hit: bool) -> None:
    record = {"kind": kind, "model": model, "latency_ms": latency_ms,
              "input_tokens": input_tokens, "output_tokens": output_tokens,
              "cache_hit": cache_hit}
    for calls in _trackers:
        calls.append(record)
    DATA_DIR.mkdir(exist_ok=True)
    file_exists = LOG_CSV.exists()
    with open(LOG_CSV, "a", newline="") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(["timestamp", "kind", "model", "latency_ms",
                              "input_tokens", "output_tokens", "cache_hit"])
        writer.writerow([time.time(), kind, model, round(latency_ms, 1),
                          input_tokens, output_tokens, cache_hit])


class GeminiProvider:
    """Wraps google-genai. Instantiated lazily so importing llm.py never
    requires a key -- only calling it does."""

    def __init__(self):
        api_key = os.environ.get("GEMINI_API_KEY")
        if not api_key:
            raise RuntimeError(
                "GEMINI_API_KEY is not set. Copy .env.example to .env and fill it in "
                "(get a key at https://aistudio.google.com/apikey)."
            )
        from google import genai  # local import: keep this module importable without the SDK too
        self._genai = genai
        self._types = genai.types
        # Disable the SDK's own retry loop (tenacity in _retrying() owns retries; stacking
        # both multiplies wait time on a hard quota error) and bound each request.
        self._client = genai.Client(
            api_key=api_key,
            http_options=genai.types.HttpOptions(
                timeout=int(TIMEOUT_SECONDS * 1000),
                retry_options=genai.types.HttpRetryOptions(attempts=1),
            ),
        )

    def generate(self, prompt: str, model: str) -> tuple[str, int, int]:
        @_retrying()
        def call():
            return self._client.models.generate_content(model=model, contents=prompt)

        resp = call()
        usage = resp.usage_metadata
        return resp.text, usage.prompt_token_count or 0, usage.candidates_token_count or 0

    def generate_json(self, prompt: str, schema: Type[BaseModel], model: str) -> tuple[dict, int, int]:
        types = self._types

        @_retrying()
        def call():
            return self._client.models.generate_content(
                model=model,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=schema,
                ),
            )

        resp = call()
        usage = resp.usage_metadata
        parsed = resp.parsed
        data = parsed.model_dump() if isinstance(parsed, BaseModel) else json.loads(resp.text)
        return data, usage.prompt_token_count or 0, usage.candidates_token_count or 0

    def research(self, prompt: str, model: str) -> tuple[dict, int, int]:
        types = self._types
        tool = types.Tool(google_search=types.GoogleSearch())

        @_retrying()
        def call():
            return self._client.models.generate_content(
                model=model,
                contents=prompt,
                config=types.GenerateContentConfig(tools=[tool]),
            )

        resp = call()
        usage = resp.usage_metadata

        sources: list[str] = []
        candidates = resp.candidates or []
        if candidates and candidates[0].grounding_metadata:
            for chunk in candidates[0].grounding_metadata.grounding_chunks or []:
                if chunk.web and chunk.web.uri and chunk.web.uri not in sources:
                    sources.append(chunk.web.uri)

        result = {"text": resp.text or "", "sources": sources}
        return result, usage.prompt_token_count or 0, usage.candidates_token_count or 0


PROVIDERS = {"gemini": GeminiProvider}
_provider_instance = None


def _get_provider():
    global _provider_instance
    if _provider_instance is None:
        provider_cls = PROVIDERS.get(LLM_PROVIDER)
        if provider_cls is None:
            raise RuntimeError(
                f"Unknown LLM_PROVIDER={LLM_PROVIDER!r}. Available: {list(PROVIDERS)}"
            )
        _provider_instance = provider_cls()
    return _provider_instance


def generate(prompt: str, model: str | None = None) -> str:
    model = model or FAST_MODEL_DEFAULT
    key = _cache_key("generate", model, prompt)
    cached = _cache_get(key)
    if cached is not None:
        _log_call("generate", model, 0.0, 0, 0, cache_hit=True)
        return cached["text"]

    start = time.perf_counter()
    text, in_tok, out_tok = _get_provider().generate(prompt, model)
    latency_ms = (time.perf_counter() - start) * 1000

    _cache_set(key, {"text": text})
    _log_call("generate", model, latency_ms, in_tok, out_tok, cache_hit=False)
    time.sleep(SLEEP_SECONDS)
    return text


def generate_json(prompt: str, schema: Type[T], model: str | None = None) -> T:
    model = model or FAST_MODEL_DEFAULT
    key = _cache_key("generate_json", model, prompt, extra=schema.__name__)
    cached = _cache_get(key)
    if cached is not None:
        _log_call("generate_json", model, 0.0, 0, 0, cache_hit=True)
        return schema.model_validate(cached["data"])

    start = time.perf_counter()
    data, in_tok, out_tok = _get_provider().generate_json(prompt, schema, model)
    latency_ms = (time.perf_counter() - start) * 1000

    validated = schema.model_validate(data)
    _cache_set(key, {"data": validated.model_dump()})
    _log_call("generate_json", model, latency_ms, in_tok, out_tok, cache_hit=False)
    time.sleep(SLEEP_SECONDS)
    return validated


def research(prompt: str, model: str | None = None) -> dict:
    model = model or SMART_MODEL_DEFAULT
    key = _cache_key("research", model, prompt)
    cached = _cache_get(key)
    if cached is not None:
        _log_call("research", model, 0.0, 0, 0, cache_hit=True)
        return cached

    start = time.perf_counter()
    result, in_tok, out_tok = _get_provider().research(prompt, model)
    latency_ms = (time.perf_counter() - start) * 1000

    _cache_set(key, result)
    _log_call("research", model, latency_ms, in_tok, out_tok, cache_hit=False)
    time.sleep(SLEEP_SECONDS)
    return result


def research_json(prompt: str, schema: Type[T], model: str | None = None,
                   json_model: str | None = None) -> T:
    """research() then generate_json() -- Gemini can't combine the google_search
    tool with response_schema in a single call, so this does it in two."""
    findings = research(prompt, model=model)
    sources_block = "\n".join(f"- {u}" for u in findings["sources"]) or "(no sources found)"
    followup = (
        f"Based on this research:\n\n{findings['text']}\n\nSources:\n{sources_block}\n\n"
        f"Now answer the original request as structured JSON: {prompt}\n"
        f"Include the sources above in any \"sources\" field the schema defines."
    )
    return generate_json(followup, schema, model=json_model)
