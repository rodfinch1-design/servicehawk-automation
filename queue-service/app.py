"""
ServiceHawk AI — Autonomous Setup Job Queue
===========================================
A minimal FastAPI service that sits on the VPS and brokers jobs between
n8n (producer) and the Mac mini worker (consumer).

Flow:
  1. n8n Workflow S creates a GHL sub-account via Agency API
  2. n8n POSTs to /api/jobs to enqueue a 'setup_subaccount' job
  3. Mac mini worker polls GET /api/jobs/next every 30s
  4. Worker processes the job (scrape site + Chrome MCP UI automation)
  5. Worker PUTs results to /api/jobs/{id}
  6. n8n can poll GET /api/jobs/{id} or subscribe to a callback webhook

Persistence: SQLite at /var/lib/servicehawk-queue/jobs.db
Auth:        Bearer token in SERVICEHAWK_SHARED_SECRET env var
Port:        7901 (reverse-proxied by Caddy at servicehawkai.com/api/jobs/*)
"""
import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import BaseModel

import ghl_oauth
import ghl_provision

DB_PATH = os.environ.get("SERVICEHAWK_DB_PATH", "/var/lib/servicehawk-queue/jobs.db")
SHARED_SECRET = os.environ.get("SERVICEHAWK_SHARED_SECRET", "")
if not SHARED_SECRET:
    raise RuntimeError("SERVICEHAWK_SHARED_SECRET must be set")

os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)


@contextmanager
def db():
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
    finally:
        conn.close()


def init_schema():
    with db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS setup_jobs (
                id              TEXT PRIMARY KEY,
                job_type        TEXT NOT NULL,
                status          TEXT NOT NULL DEFAULT 'queued',
                location_id     TEXT,
                customer_email  TEXT,
                input_json      TEXT NOT NULL,
                output_json     TEXT,
                error           TEXT,
                attempts        INTEGER NOT NULL DEFAULT 0,
                created_at      INTEGER NOT NULL,
                started_at      INTEGER,
                finished_at     INTEGER,
                worker_id       TEXT
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_status_created ON setup_jobs(status, created_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_location ON setup_jobs(location_id)")


init_schema()
app = FastAPI(title="ServiceHawk Setup Queue", version="1.0.0")


def check_auth(authorization: Optional[str] = Header(None)):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "missing bearer token")
    token = authorization.removeprefix("Bearer ").strip()
    if token != SHARED_SECRET:
        raise HTTPException(401, "invalid token")


class EnqueueJob(BaseModel):
    job_type: str
    location_id: Optional[str] = None
    customer_email: Optional[str] = None
    input: dict


class UpdateJob(BaseModel):
    status: Optional[str] = None
    output: Optional[dict] = None
    error: Optional[str] = None


@app.get("/health")
def health():
    return {"ok": True, "ts": int(time.time())}


@app.post("/api/jobs", dependencies=[Depends(check_auth)])
def enqueue(job: EnqueueJob):
    """Create a new job. Called by n8n after sub-account create."""
    job_id = f"job_{uuid.uuid4().hex[:16]}"
    now = int(time.time())
    with db() as conn:
        conn.execute(
            """INSERT INTO setup_jobs (id, job_type, status, location_id, customer_email, input_json, created_at)
               VALUES (?, ?, 'queued', ?, ?, ?, ?)""",
            (job_id, job.job_type, job.location_id, job.customer_email,
             json.dumps(job.input), now),
        )
    return {"id": job_id, "status": "queued"}


@app.get("/api/jobs/next", dependencies=[Depends(check_auth)])
def next_job(worker_id: str = "default"):
    """Atomically dequeue the oldest queued job and mark it running.
       Called by the Mac mini worker in a poll loop."""
    now = int(time.time())
    with db() as conn:
        row = conn.execute(
            """SELECT id, job_type, location_id, customer_email, input_json, attempts
               FROM setup_jobs WHERE status='queued' ORDER BY created_at LIMIT 1"""
        ).fetchone()
        if not row:
            return {"job": None}
        conn.execute(
            """UPDATE setup_jobs SET status='running', started_at=?, worker_id=?, attempts=attempts+1
               WHERE id=? AND status='queued'""",
            (now, worker_id, row["id"]),
        )
    return {
        "job": {
            "id": row["id"],
            "job_type": row["job_type"],
            "location_id": row["location_id"],
            "customer_email": row["customer_email"],
            "input": json.loads(row["input_json"]),
            "attempts": row["attempts"] + 1,
        }
    }


@app.put("/api/jobs/{job_id}", dependencies=[Depends(check_auth)])
def update_job(job_id: str, update: UpdateJob):
    """Worker reports back. status should be one of: done, failed, queued (to retry)."""
    now = int(time.time())
    with db() as conn:
        existing = conn.execute("SELECT id FROM setup_jobs WHERE id=?", (job_id,)).fetchone()
        if not existing:
            raise HTTPException(404, "job not found")
        fields, values = [], []
        if update.status is not None:
            fields.append("status=?")
            values.append(update.status)
            if update.status in ("done", "failed"):
                fields.append("finished_at=?")
                values.append(now)
        if update.output is not None:
            fields.append("output_json=?")
            values.append(json.dumps(update.output))
        if update.error is not None:
            fields.append("error=?")
            values.append(update.error)
        if not fields:
            return {"ok": True}
        values.append(job_id)
        conn.execute(f"UPDATE setup_jobs SET {', '.join(fields)} WHERE id=?", values)
    return {"ok": True, "id": job_id}


@app.get("/api/jobs/{job_id}", dependencies=[Depends(check_auth)])
def get_job(job_id: str):
    with db() as conn:
        row = conn.execute(
            """SELECT id, job_type, status, location_id, customer_email, input_json, output_json,
                      error, attempts, created_at, started_at, finished_at, worker_id
               FROM setup_jobs WHERE id=?""",
            (job_id,),
        ).fetchone()
    if not row:
        raise HTTPException(404, "job not found")
    d = dict(row)
    d["input"] = json.loads(d.pop("input_json"))
    d["output"] = json.loads(d["output_json"]) if d.get("output_json") else None
    d.pop("output_json", None)
    return d


@app.get("/api/jobs", dependencies=[Depends(check_auth)])
def list_jobs(status: Optional[str] = None, limit: int = 50):
    q = "SELECT id, job_type, status, location_id, customer_email, attempts, created_at, finished_at FROM setup_jobs"
    values = []
    if status:
        q += " WHERE status=?"
        values.append(status)
    q += " ORDER BY created_at DESC LIMIT ?"
    values.append(limit)
    with db() as conn:
        rows = conn.execute(q, values).fetchall()
    return {"jobs": [dict(r) for r in rows]}


# ----------------------------------------------------------------------------
# GHL OAuth + API-first provisioning (replaces the Mac-mini setup phases)
# ----------------------------------------------------------------------------
class ProvisionReq(BaseModel):
    location_id: str
    customer_email: Optional[str] = None
    customer_name: Optional[str] = None
    business: Optional[str] = None
    product: Optional[str] = None
    phone_hint: Optional[str] = None
    hours: Optional[str] = None
    services: Optional[str] = None
    service_areas: Optional[str] = None
    price_guide: Optional[str] = None


@app.get("/oauth/install")
def oauth_install():
    """One-time: owner visits this to authorize the app on the agency."""
    if not ghl_oauth.CLIENT_ID:
        raise HTTPException(500, "GHL_CLIENT_ID not configured")
    return RedirectResponse(ghl_oauth.authorize_url())


@app.get("/oauth/callback", response_class=HTMLResponse)
def oauth_callback(code: Optional[str] = None, error: Optional[str] = None):
    """GHL redirects here after authorize. Exchanges the code, stores tokens."""
    if error:
        return HTMLResponse(f"<h2>Authorization failed</h2><p>{error}</p>", status_code=400)
    if not code:
        return HTMLResponse("<h2>Missing ?code</h2>", status_code=400)
    try:
        res = ghl_oauth.exchange_code(code)
    except Exception as e:  # noqa: BLE001 - surface the GHL error to the browser
        return HTMLResponse(f"<h2>Token exchange failed</h2><pre>{e}</pre>", status_code=502)
    return HTMLResponse(
        "<h2>ServiceHawk Provisioner connected.</h2>"
        f"<p>Scopes: {res.get('scope')}</p>"
        "<p>You can close this tab. Provisioning is now fully automated.</p>"
    )


@app.get("/oauth/status", dependencies=[Depends(check_auth)])
def oauth_status():
    return ghl_oauth.status()


@app.post("/api/provision", dependencies=[Depends(check_auth)])
def api_provision(req: ProvisionReq):
    """Called by n8n right after the sub-account is created. Runs the full
    deterministic provisioning (custom values + admin user + verify) by API."""
    result = ghl_provision.provision(req.location_id, req.model_dump())
    # Record an audit row so provisioning is queryable like the old jobs.
    job_id = f"prov_{uuid.uuid4().hex[:16]}"
    now = int(time.time())
    with db() as conn:
        conn.execute(
            """INSERT INTO setup_jobs
                   (id, job_type, status, location_id, customer_email, input_json,
                    output_json, created_at, started_at, finished_at, worker_id)
               VALUES (?, 'api_provision', ?, ?, ?, ?, ?, ?, ?, ?, 'vps-api')""",
            (job_id, result.get("status", "failed"), req.location_id, req.customer_email,
             json.dumps(req.model_dump()), json.dumps(result), now, now, now),
        )
    return {"id": job_id, **result}
