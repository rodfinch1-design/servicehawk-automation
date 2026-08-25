# ServiceHawk automation stack

Production automation behind ServiceHawkAI, a company that sells AI voice agents,
chat bots, and review automation to small home-service businesses. Everything here
runs live: a self-hosted n8n instance in Docker on a Linux VPS, a FastAPI and SQLite
job queue, and the workflows that carry a lead from first contact to a provisioned,
onboarded client.

Credentials, client identifiers, phone numbers, and webhook paths are redacted.
The topology, node logic, and code are the real thing.

## What's here

### queue-service/app.py
FastAPI + SQLite job queue that coordinates client setup work between the VPS and a
worker machine. Bearer-token auth from environment, atomic dequeue-and-lock, job
status lifecycle, and plain-JSON errors. Built to be operated by someone other than
the person who wrote it.

### workflows/

Exported from the production n8n database, then sanitized.

- **service-provisioning-router.json**: webhook intake, service determination, three
  parallel configure branches (voice agent / chat bot / reviews) with CRM updates and
  no-op merges, result summarization, onboarding trigger, and an audit log to ClickUp.
  `provisioning-router-canvas.svg` is the same workflow rendered from this JSON.
- **voice-agent-demo.json**: the voice-agent demo flow behind servicehawkai.com/demo.html.
- **daily-status-monitor.json**: scheduled health check across the pipeline; reports
  stalled leads and failures to a human instead of failing silently.

## Design habits these files show

- Failure states, timeouts, and human escalation on every path that can hang.
- A person finds out when something breaks, because the path to that person is built.
- Operator documentation over tribal knowledge.
- Deterministic checks around anything an automation claims to have done.
