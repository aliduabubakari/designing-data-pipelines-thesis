# Draft-First PipeSpec Generator

Greenfield application for turning `user intent + optional pipeline description + local data paths` into a reviewable PipeSpec draft first, then validated PipeSpec JSON and YAML after human approval.

## Stack

- Backend: FastAPI, Pydantic, LangGraph
- Persistence: LangGraph checkpointer with a Postgres-ready local setup
- UI: React + Vite
- Validation: `pipespec_schema_v1.json`

## Run the backend

```bash
uv venv .venv
uv pip install --python .venv/bin/python -e '.[dev]'
docker compose up -d postgres
.venv/bin/uvicorn pipespec_generator.main:app --reload
```

## Run the frontend

```bash
cd frontend
npm install
npm run dev
```

## Test

```bash
.venv/bin/pytest
```
