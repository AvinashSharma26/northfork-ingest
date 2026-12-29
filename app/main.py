"""HTTP API. Run with: uvicorn --factory app.main:create_app"""
import hmac
import html
import json
import logging
import os
import sys
import time
import uuid
from collections import Counter
from datetime import date
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from .db import make_engine
from .ranking import GapWeights
from .store import Store

log = logging.getLogger("ingest")


def setup_logging():
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    log.handlers, log.propagate = [handler], False
    log.setLevel(logging.INFO)


def event(name, **fields):
    """Callers pass counts, codes and route templates only: never member data."""
    log.info(json.dumps({"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                         "event": name, **fields}))


def store_from_env():
    secret = os.environ.get("ID_SECRET", "")
    if not secret:
        if os.environ.get("APP_ENV") == "production":
            raise RuntimeError("ID_SECRET must be set in production")
        secret = "local-development-only"
    if os.environ.get("APP_ENV") == "production" and not os.environ.get("DATABASE_URL"):
        raise RuntimeError("DATABASE_URL must be set in production")
    return Store(make_engine(os.environ.get("DATABASE_URL", "sqlite:///local.db")), secret,
                 weights=GapWeights.from_env())


def parse_keys(text):
    """API_KEYS = "tenant:role:key,tenant:role:key", role = agent | admin."""
    keys = []
    for item in filter(None, (part.strip() for part in text.split(","))):
        tenant, role, key = item.split(":", 2)
        if role not in ("agent", "admin") or len(key) < 16:
            raise RuntimeError("API_KEYS: role must be agent/admin and keys 16+ characters")
        keys.append((tenant, role, key))
    return keys


class MemberBatch(BaseModel):
    source: str = Field(min_length=1, max_length=64)
    snapshot_date: str | None = None
    data: list = Field(max_length=1000)


class ClaimBatch(BaseModel):
    source: str = Field(min_length=1, max_length=64)
    data: list = Field(max_length=1000)


class Lookup(BaseModel):
    source: str
    mbr_id: str


class Search(BaseModel):
    last_name: str | None = None
    first_name: str | None = None
    gap: str | None = None
    care_manager: str | None = None
    contactable: bool | None = None
    limit: int = Field(50, ge=1, le=100)
    offset: int = Field(0, ge=0)


def create_app(store=None, api_keys=None):
    setup_logging()
    store = store or store_from_env()
    keys = parse_keys(api_keys if api_keys is not None else os.environ.get("API_KEYS", ""))
    tenants = sorted({tenant for tenant, _, _ in keys})
    metrics = Counter()
    if os.environ.get("SEED_DIR"):
        from .cli import load_dir
        folder = Path(__file__).resolve().parent.parent / os.environ["SEED_DIR"]
        for result in load_dir(store, folder, "northfork", "veridian"):
            event("seed", **result)

    app = FastAPI(title="Northfork member ingest and merge", version="1.0")
    bearer = HTTPBearer(auto_error=False)

    def caller(request: Request, credentials: HTTPAuthorizationCredentials = Depends(bearer)):
        given = credentials.credentials.encode() if credentials else b""
        found = None
        for tenant, role, key in keys:
            if hmac.compare_digest(given, key.encode()):
                found = (tenant, role)
        if not found:
            raise HTTPException(401, "missing or unknown API key",
                                headers={"WWW-Authenticate": "Bearer"})
        request.state.tenant = found[0]
        return found

    def reader(who=Depends(caller)):
        return who[0]

    def admin(who=Depends(caller)):
        if who[1] != "admin":
            raise HTTPException(403, "admin key required")
        return who[0]

    @app.middleware("http")
    async def observe(request: Request, call_next):
        start, request_id, error = time.perf_counter(), uuid.uuid4().hex[:12], None
        try:
            response = await call_next(request)
        except Exception as exc:  # Log the type only: messages can quote data.
            error = type(exc).__name__
            response = JSONResponse({"detail": "internal error", "request_id": request_id}, 500)
        # The route template, not the URL, so IDs and stray query text stay out of logs.
        route = getattr(request.scope.get("route"), "path", "unmatched")
        metrics[("http_requests_total", request.method, route, response.status_code)] += 1
        event("request", request_id=request_id, method=request.method, route=route,
              status=response.status_code, ms=round((time.perf_counter() - start) * 1000, 1),
              tenant=getattr(request.state, "tenant", None), error=error)
        response.headers["X-Request-ID"] = request_id
        response.headers["Cache-Control"] = "no-store"  # Shared workstations.
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid(_, exc):
        # FastAPI's default echoes the submitted input back; drop it.
        return JSONResponse({"detail": [{"loc": list(e["loc"]), "msg": e["msg"]}
                                        for e in exc.errors()]}, 422)

    def record(kind, tenant, result):
        for name in ("applied", "unchanged", "dead_lettered"):
            metrics[("ingest_records_total", kind, name)] += result[name]
        event("ingest", tenant=tenant, kind=kind, **result)
        return result

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz():
        try:
            store.ready()
        except Exception as exc:
            event("not_ready", error=type(exc).__name__)
            return JSONResponse({"status": "database unavailable"}, 503)
        return {"status": "ready"}

    @app.post("/v1/ingest/members")
    def ingest_members(batch: MemberBatch, tenant: str = Depends(admin)):
        return record("member", tenant, store.ingest(
            tenant, batch.source, "member", batch.data, batch.snapshot_date))

    @app.post("/v1/ingest/claims")
    def ingest_claims(batch: ClaimBatch, tenant: str = Depends(admin)):
        return record("claim", tenant, store.ingest(tenant, batch.source, "claim", batch.data))

    @app.get("/v1/members/{member_id}")
    def get_member(member_id: str, tenant: str = Depends(reader)):
        found = store.get(tenant, member_id)
        if not found:
            raise HTTPException(404, "not found")
        return found

    @app.get("/v1/members/{member_id}/history")
    def member_history(member_id: str, tenant: str = Depends(reader)):
        found = store.get(tenant, member_id)
        if not found:
            raise HTTPException(404, "not found")
        return {"id": found["id"], "events": store.history(tenant, found["id"])}

    # Lookup and search are POST so member identifiers never appear in a URL.
    @app.post("/v1/members/lookup")
    def lookup(body: Lookup, tenant: str = Depends(reader)):
        found = store.lookup(tenant, body.source, body.mbr_id)
        if not found:
            raise HTTPException(404, "not found")
        return found

    @app.post("/v1/members/search")
    def search(body: Search, tenant: str = Depends(reader)):
        if body.first_name and not body.last_name:
            raise HTTPException(422, "first_name needs last_name")
        return store.search(tenant, **body.model_dump())

    @app.get("/v1/worklist")
    def worklist(tenant: str = Depends(reader), gap: str | None = None,
                 limit: int = Query(50, ge=1, le=100), offset: int = Query(0, ge=0)):
        return store.worklist(tenant, gap, limit, offset)

    @app.get("/v1/worklist/today")
    def todays_calls(tenant: str = Depends(reader), as_of: date | None = None):
        """Today's 20: who to call first. Pass as_of to preview another date."""
        return store.todays_calls(tenant, as_of)

    @app.get("/v1/admin/review-queue")
    def review_queue(tenant: str = Depends(admin)):
        return {"groups": store.review_queue(tenant)}

    @app.get("/v1/admin/dead-letters")
    def dead_letters(tenant: str = Depends(admin)):
        return {"items": store.dead_letters(tenant)}

    @app.post("/v1/admin/dead-letters/retry")
    def retry(tenant: str = Depends(admin)):
        return store.retry_dead_letters(tenant)

    @app.get("/metrics", response_class=PlainTextResponse)
    def prometheus():
        lines = []
        for (name, *labels), value in sorted(metrics.items(), key=str):
            names = (("method", "route", "status") if name.startswith("http")
                     else ("kind", "result"))
            text = ",".join(f'{n}="{v}"' for n, v in zip(names, labels))
            lines.append(f"{name}{{{text}}} {value}")
        return "\n".join(lines) + "\n"

    @app.get("/", include_in_schema=False, response_class=HTMLResponse)
    @app.get("/status", response_class=HTMLResponse)
    def status():
        """Public, so it shows totals only and no member data."""
        rows = {tenant: store.stats(tenant) for tenant in tenants}
        names = list(next(iter(rows.values()), {}))
        head = "".join(f"<th>{html.escape(t)}</th>" for t in rows)
        body = "".join(
            f"<tr><td>{n.replace('_', ' ')}</td>"
            + "".join(f"<td>{html.escape(str(rows[t][n] if rows[t][n] is not None else '-'))}</td>"
                      for t in rows) + "</tr>" for n in names)
        return ("<!doctype html><html lang=en><meta charset=utf-8><title>Ingest status</title>"
                "<style>body{font:16px system-ui;margin:2rem;max-width:44rem}td,th{padding:.4rem "
                "1rem;border-bottom:1px solid #ddd;text-align:left}</style>"
                "<h1>Ingest status</h1><p>Totals only. Synthetic data. "
                "<a href=/docs>API docs</a></p>"
                f"<table><tr><th>Tenant</th>{head}</tr>{body}</table></html>")

    return app
