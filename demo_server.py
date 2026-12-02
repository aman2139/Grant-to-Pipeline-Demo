"""Web UI for the live grant-to-pipeline demo.

    python demo_server.py                    # then open http://localhost:8000
    (or: uvicorn demo_server:app --port 8000 --timeout-graceful-shutdown 3)

Endpoints:
    GET  /                       the demo page (static/demo.html)
    GET  /api/status             key present? recorded run available? run in progress?
    POST /api/run                {"mode": "live"|"replay", "top_n": 5, "speed": 1.0}
    POST /api/stop               stop the current run (open Claude streams close; replay not overwritten)
    GET  /api/runs               saved runs, newest first (archive, last run, committed sample)
    POST /api/worked/reset       Start fresh: New accounts stops skipping earlier districts
    GET  /api/runs/{id}          one saved run's accounts and contacts
    GET  /api/runs/{id}/{kind}.csv  that run's HubSpot companies / contacts CSV
    GET  /api/events?since=N     SSE stream of run events from index N
    GET  /api/export/{kind}.csv  kind = companies | contacts (HubSpot import format)
    POST /api/push               push the finished accounts to HubSpot (needs HUBSPOT_TOKEN)
"""
from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel

import demo_engine as engine

STATIC = Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    # Server stopping (Ctrl+C or a code reload) during a run: stop it properly, so open Claude
    # streams close and, with New accounts on, contacts already found are saved first.
    run = engine.current_run()
    if run and not run.finished:
        run.stop()
        await asyncio.to_thread(run.wait_finished, 10.0)


app = FastAPI(title="Grant-to-Pipeline demo", lifespan=lifespan)


class RunRequest(BaseModel):
    mode: str = "live"
    top_n: int = 5
    speed: float = 1.0
    run_id: str | None = None      # replay this saved run (see /api/runs) instead of the latest
    new_only: bool = False         # live: skip districts already in saved runs


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC / "demo.html")


@app.get("/api/status")
def status() -> dict:
    run = engine.current_run()
    src = engine.replay_source()
    return {
        "has_key": engine.has_api_key(),
        "has_hubspot": bool(os.environ.get("HUBSPOT_TOKEN")),
        "key_malformed": engine.api_key_malformed(),
        "has_apollo": engine.has_apollo_key(),
        "worked_count": len(engine.worked_districts()),
        "replay_available": bool(src),
        "replay_source": src.name if src else None,
        "running": bool(run and not run.finished),
        "has_results": bool(run and run.accounts),
        "models": {"research": engine.RESEARCH_MODEL, "draft": engine.DRAFT_MODEL,
                   "match": engine.ADJUDICATION_MODEL},
    }


@app.post("/api/run")
def run(req: RunRequest) -> dict:
    if req.mode not in ("live", "replay"):
        raise HTTPException(400, "mode must be live or replay")
    if req.mode == "live" and engine.api_key_malformed():
        raise HTTPException(400, "The Anthropic key in .env contains a space or a character like '…', "
                                 "so it was probably copied shortened. Copy the full key again and restart the server")
    if req.mode == "live" and not engine.has_api_key():
        raise HTTPException(400, "No Anthropic key (ANTHROPIC_API_KEY or DEMO_ANTHROPIC_API_KEY) -- use replay mode or add the key")
    source = None
    if req.mode == "replay" and req.run_id:
        source = engine.run_path(req.run_id)
        if not source:
            raise HTTPException(404, "That saved run no longer exists")
    elif req.mode == "replay" and not engine.replay_source():
        raise HTTPException(400, "No recorded run yet -- do one live run first")
    try:
        engine.start_run(req.mode, max(1, min(req.top_n, 12)), max(0.25, min(req.speed, 8.0)), source,
                         new_only=req.new_only)
    except RuntimeError as e:
        raise HTTPException(409, str(e))
    return {"ok": True}


@app.get("/api/runs")
def runs() -> dict:
    """Every finished saved run, newest first, plus how many districts New accounts would skip."""
    return {"runs": engine.list_runs(), "worked_count": len(engine.worked_districts())}


@app.post("/api/worked/reset")
def worked_reset() -> dict:
    """Start fresh: New accounts stops skipping districts from earlier runs. History is kept."""
    engine.reset_worked()
    return {"ok": True, "worked_count": 0}


def _saved_run(run_id: str) -> dict:
    path = engine.run_path(run_id)
    run = engine.read_run(path) if path else None
    if not run:
        raise HTTPException(404, "That saved run doesn't exist or didn't finish")
    return run


@app.get("/api/runs/{run_id}")
def run_detail(run_id: str) -> dict:
    run = _saved_run(run_id)
    done = run["done"]
    return {"id": run_id, "summary": done.get("summary"), "accounts": done.get("accounts") or [],
            "started_at": run["start"].get("started_at")}


@app.get("/api/runs/{run_id}/{kind}.csv")
def run_export(run_id: str, kind: str) -> Response:
    accounts = _saved_run(run_id)["done"].get("accounts") or []
    if kind == "companies":
        body = engine.to_csv([engine.company_row(a) for a in accounts], engine.COMPANY_COLUMNS)
    elif kind == "contacts":
        body = engine.to_csv([c for a in accounts for c in engine.contact_rows(a)], engine.CONTACT_COLUMNS)
    else:
        raise HTTPException(404, "kind must be companies or contacts")
    return Response(body, media_type="text/csv", headers={
        "Content-Disposition": f'attachment; filename="hubspot_{kind}_{run_id}.csv"'})


@app.post("/api/stop")
def stop() -> dict:
    run = engine.current_run()
    if not run or run.finished:
        return {"ok": True, "running": False}
    run.stop()
    return {"ok": True, "running": True}


@app.get("/api/events")
async def events(since: int = 0) -> StreamingResponse:
    run = engine.current_run()
    if run is None:
        raise HTTPException(404, "no run started")

    async def gen():
        idx = since
        while True:
            batch = await asyncio.to_thread(run.wait_events, idx, 10.0)
            for ev in batch:
                yield f"id: {ev['i']}\ndata: {json.dumps(ev)}\n\n"
            idx += len(batch)
            if run.finished and idx >= len(run.events):
                yield "event: end\ndata: {}\n\n"
                return
            if not batch:
                yield ": keepalive\n\n"

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/api/export/{kind}.csv")
def export(kind: str) -> Response:
    run = engine.current_run()
    if not run or not run.accounts:
        raise HTTPException(404, "no finished run to export")
    if kind == "companies":
        body = engine.to_csv([engine.company_row(a) for a in run.accounts], engine.COMPANY_COLUMNS)
    elif kind == "contacts":
        body = engine.to_csv([c for a in run.accounts for c in engine.contact_rows(a)],
                             engine.CONTACT_COLUMNS)
    else:
        raise HTTPException(404, "kind must be companies or contacts")
    return Response(body, media_type="text/csv", headers={
        "Content-Disposition": f'attachment; filename="hubspot_{kind}_svpp.csv"'})


@app.post("/api/push")
def push_to_hubspot() -> JSONResponse:
    run = engine.current_run()
    if not run or not run.accounts:
        raise HTTPException(404, "no finished run to push")
    if not os.environ.get("HUBSPOT_TOKEN"):
        raise HTTPException(400, "HUBSPOT_TOKEN is not set")
    import push
    import requests
    pushed = []
    try:
        push.ensure_custom_properties()
        for a in run.accounts:
            row = {
                "recipient": a["display_name"], "matched_district_name": a["display_name"],
                "state": a["state"], "award_amount": a["award_amount"],
                "total_score": (a.get("score") or {}).get("total", 0), "why_now": a.get("why_now", ""),
                "draft_email": a.get("email", ""),
            }
            cid = push.upsert_company(row, a.get("routed_to", ""))
            push.create_followup_task(cid, row, a.get("routed_to", ""))
            pushed.append({"name": a["display_name"], "company_id": cid})
    except requests.HTTPError as e:
        code = e.response.status_code if e.response is not None else "?"
        hint = " Check that HUBSPOT_TOKEN is valid and has CRM write scopes." if code in (401, 403) else ""
        raise HTTPException(502, f"HubSpot refused the push ({code}) after {len(pushed)} companies.{hint}")
    except requests.RequestException as e:
        raise HTTPException(502, f"Couldn't reach HubSpot ({type(e).__name__}) after {len(pushed)} companies.")
    return JSONResponse({"pushed": pushed})


if __name__ == "__main__":
    # `python demo_server.py` is the simplest way to start the demo. It reloads when code changes,
    # and on Ctrl+C or a reload it waits at most 3 s for open browser streams instead of until the
    # current run ends (a browser watching a run keeps its event stream open).
    import uvicorn
    port = int(os.environ.get("PORT", "8000"))
    print(f"Grant -> Pipeline demo: open http://localhost:{port}  (Ctrl+C to stop)")
    uvicorn.run("demo_server:app", host="127.0.0.1", port=port, reload=True, timeout_graceful_shutdown=3)
