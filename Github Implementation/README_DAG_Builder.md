# DAG Builder

DAG Builder converts Jupyter notebooks into production-ready Python stage scripts and Airflow DAGs. It operates in two complementary modes depending on the type of notebook you are working with:

- **SemT Mode** — deterministic, zero-LLM conversion for notebooks that use the `semt_py` library (load, reconcile, extend, download operations). Uses `DockerOperator` in Airflow.
- **General Pipeline Mode** — LLM-assisted conversion for any data pipeline notebook, grounded in a formal role vocabulary. Uses `PythonOperator` in Airflow, delivered via a REST API and optional web UI.

Both modes share the same inter-stage state contract (`run(state: dict) -> dict`), the same `PipelineFileManager` for JSON state hand-off, and the same Airflow XCom pattern.

## Validator and Boundary Routing

Boundary routing is now score-based (not import-only):

- `detect_boundary(path)` returns `route`, `confidence`, `semt_score`, `generic_score`, and `reasons`.
- `detect_semt(path)` remains available for compatibility and maps to `route == "semt_template"`.
- Notebook validation supports profiles:
  - `profile="generic"` (default)
  - `profile="semt"` (SemT-aware rule policy + SemT structural checks)

See [validator_boundary_profiles.md](docs/validator_boundary_profiles.md) for details.

---

## Architecture

```
┌────────────────────────────────────────────────────────────────────────────┐
│                              DAG Builder                                   │
│                                                                            │
│   ┌──────────────────────────────┐   ┌──────────────────────────────┐    │
│   │         SemT Mode            │   │    General Pipeline Mode     │    │
│   │  nb2scripts CLI              │   │    dagbuilder serve          │    │
│   │  Deterministic, no LLM       │   │    LLM-assisted, vocabulary  │    │
│   │  DockerOperator DAG          │   │    PythonOperator DAG        │    │
│   └──────────────┬───────────────┘   └──────────────┬───────────────┘    │
│                  │                                   │                     │
│   ┌──────────────▼───────────────────────────────────▼───────────────┐   │
│   │                        Parsing Layer                              │   │
│   │  nbformat + AST → CellUnit                                        │   │
│   │  (extracted_imports, extracted_calls, defined_variables,          │   │
│   │   referenced_variables, has_io_boundary, requires_review)         │   │
│   └──────────────────────────────────┬────────────────────────────────┘   │
│                                      │  General Pipeline only             │
│              ┌───────────────────────▼──────────────────────┐            │
│              │               Grouping Layer                  │            │
│              │  PreambleAbsorber  (two-pass import extract)  │            │
│              │  → IntraCellSplitter (AST phase boundaries)   │            │
│              │  → BoundaryDetector  (IO-type transitions)    │            │
│              │  → DependencyGraph   (variable-level deps)    │            │
│              │  → Grouper           (→ StageGroup list)      │            │
│              └───────────────────────┬──────────────────────┘            │
│                                      │                                     │
│              ┌───────────────────────▼──────────────────────┐            │
│              │            Classification Layer               │            │
│              │  VocabularyRegistry (22 roles, 8 families)    │            │
│              │  → Heuristic classifier (fast, rule-based)    │            │
│              │  → LLM classifier     (ambiguous cases)       │            │
│              │  → StepRole (primary, secondary, modifiers,   │            │
│              │              confidence, ambiguity_flags)      │            │
│              └───────────────────────┬──────────────────────┘            │
│                                      │                                     │
│              ┌───────────────────────▼──────────────────────┐            │
│              │              Generation Layer                 │            │
│              │  Sanitizer           (strip notebook artifacts)│            │
│              │  → ScriptGenerator   (LLM fills run() only)   │            │
│              │     └─ CodeRepair    (4-step repair chain)    │            │
│              │     └─ ExecStub      (guaranteed fallback)    │            │
│              │  → RequirementsInferrer (map + LLM fallback)  │            │
│              │  → DagGenerator      (→ PipelineSpec)         │            │
│              └───────────────────────┬──────────────────────┘            │
│                                      │                                     │
│   ┌──────────────────────────────────▼────────────────────────────────┐  │
│   │                          Service Layer                             │  │
│   │  FastAPI  /convert · /jobs/{id}/status · /jobs/{id}/download       │  │
│   │  JobStore (persistent, survives restarts)                          │  │
│   │  Streamlit UI (upload · progress · results · zip download)         │  │
│   └────────────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────────────┘
```

### Shared State Contract

Every generated stage script — in both modes — follows the same contract:

```
Stage 1:   state = {"input_file_path": "<path to CSV>"}
           run(state) → state["output_file_path"] = "<parquet path>"

Stage N:   state["output_file_path"] → reload DataFrame
           run(state) → state["output_file_path"] = "<updated parquet path>"
```

The `run(state: dict) -> dict` function signature is universal. In SemT mode the body is deterministically rendered from a template; in General Pipeline mode the body is LLM-generated and the scaffold around it is fixed.

---

## SemT Mode

SemT Mode converts a Jupyter notebook that uses the `semt_py` library into production-ready, deterministic Python stage scripts and an Airflow DAG. It enables you to:

- Detect and extract pipeline operations from a notebook (load, reconcile, extend, download).
- Generate runnable stage scripts that pass JSON state between steps.
- Generate a working Airflow DAG that orchestrates those scripts using `DockerOperator`.
- Optionally scaffold and run a complete local stack (Airflow + runner + backend) via Docker Compose.

This project can be used both by ML/Data engineers who already have Airflow and by beginners who want a fully dockerized sandbox to experiment with SemT pipelines.

**Features**

- Deterministic operation detection (no LLMs): load, reconcile, extend, download
- Notebook parsing with nbformat
- Jinja2-based code generation using stable templates
- JSON state handoff between stages (local files + Airflow XCom)
- Includes a scaffolded local stack (Airflow + Python runner + I2T backend) as templates
- Configurable Docker image and network for DAG tasks
- Robust script rendering with sane defaults

### Requirements

- Python 3.9+ (3.10/3.11 recommended)
- uv (recommended) or pip
- Docker & Docker Compose (for the local stack)

### Installation

Create and activate a virtual environment:

```bash
uv venv
source .venv/bin/activate
```

Install SemT DAG Builder in editable mode:

```bash
uv pip install -e .
```

Alternatively, using pip:

```bash
pip install -e .
```

This installs the `nb2scripts` CLI (and an alias `semt-dag-builder`).

### Usage

There are two common paths:

- Generate scripts/DAG only (for users with their own Airflow environment)
- Generate scripts/DAG AND scaffold a full local stack (for users who want a one-command sandbox)

**A. Convert a notebook to scripts and an Airflow DAG**

```bash
nb2scripts convert path/to/notebook.ipynb \
  --output-dir scripts \
  --generate-dag \
  --dag-name my_pipeline \
  --verbose
```

This creates:
- `scripts/`: stage scripts, `requirements.txt`, `README.md`, and `utils/file_utils.py`
- `dags/`: `my_pipeline.py`

Run the scripts manually (without Airflow) by setting environment variables:

```bash
export API_BASE_URL='http://localhost:3003'
export API_USERNAME='test'
export API_PASSWORD='test'
export DATASET_ID='5'
export DATA_DIR='/path/to/data'
export RUN_ID="$(date +%Y%m%d_%H%M%S)"

# Stage 1: Load
export INPUT_FILE_PATH="/path/to/input.csv"
python scripts/stage01_load_table.py

# Stage 2: Reconcile (uses the JSON output of Stage 1)
export INPUT_JSON_PATH="$(cat /path/to/data/$RUN_ID/current.path)"
python scripts/stage02_reconcile_poi.py

# Stage 3..N: continue similarly
```

**B. Scaffold and run a local stack (Airflow + runner + backend)**

Initialize a local stack folder with templates:

```bash
nb2scripts init-env --target stack
```

This creates `stack/` with:
- `docker-compose.yml` (runner + backend)
- `docker-compose.airflow.yml` (Airflow)
- `Dockerfile.python-runner` (builds image: `semt-pipeline:latest`)
- `Dockerfile.airflow`
- `entrypoint.sh`
- `.env.example` (copy to `.env` and customize)
- `dags/`, `scripts/`, `logs/`, `plugins/`, `data/`

Optionally clone the I2T backend into the stack:

```bash
git clone https://github.com/I2Tunimib/I2T-backend.git stack/I2T-backend
```

Configure environment variables:

```bash
cp stack/.env.example stack/.env
# Edit stack/.env for your credentials if needed
```

Convert your notebook directly into the stack folders:

```bash
nb2scripts convert path/to/notebook.ipynb \
  --output-dir stack/scripts \
  --generate-dag \
  --dag-name semt_pipeline \
  --docker-image semt-pipeline:latest \
  --docker-network app_network \
  --verbose
```

Bring up the local stack:

```bash
docker compose -f stack/docker-compose.yml -f stack/docker-compose.airflow.yml up -d --build
```

Access your services:
- Airflow Webserver: `http://localhost:8080` (user/password from `stack/.env`; defaults: `airflow`/`airflow`)
- Backend API: `http://localhost:3003`

In Airflow:
- The `semt_pipeline` DAG appears under the DAGs page.
- Place your CSV file in `stack/data/`. The DAG's first task discovers the latest `.csv` in `/app/data` (which maps to `stack/data`).
- Trigger the DAG.

### What Gets Generated (SemT Mode)

**Stage scripts (`scripts/`)**
- `stage01_load_table.py`, `stage02_reconcile_...py`, `stage0X_extend_...py`, `stage0Y_download_...py`, etc.
- `utils/file_utils.py`: minimal helper that saves JSON state under `DATA_DIR/RUN_ID` and provides load/save utilities. This is how stages pass data locally between steps and also produce an XCom-friendly path for Airflow.
- `requirements.txt`: runtime dependencies (e.g. pandas, requests, fake-useragent, PyJWT, python-dateutil, and semt-py from GitHub).
- `README.md`: short reference for the generated scripts.

**Airflow DAG (`dags/`)**
- `dag_name.py`: a DAG using `DockerOperator` to run each stage script in the runner image.
- Injects environment variables per stage, including `INPUT_FILE_PATH` for stage 1 and `INPUT_JSON_PATH` for subsequent stages (via XCom).
- Uses the configured Docker image (default: `semt-pipeline:latest`) and network (default: `app_network`).
- Mounts `/app/data` and `/app/scripts` inside the container so tasks see your files.

### Local Stack Details

The local dockerized stack is scaffolded via `nb2scripts init-env --target stack`. It contains:

- **Runner image** (`Dockerfile.python-runner`): built as `semt-pipeline:latest`
- **Airflow** (`Dockerfile.airflow`): a custom image with Airflow providers and the I2T library installed
- **Compose files:**
  - `docker-compose.yml`: python-task-runner and the backend (`node-server-api`)
  - `docker-compose.airflow.yml`: airflow-webserver, airflow-scheduler, postgres
- **`.env.example`**: environment configuration for the stack (copy to `.env`)
- **Shared volumes:**
  - `./scripts` → `/opt/airflow/scripts` and `/app/scripts`
  - `./dags` → `/opt/airflow/dags`
  - `./data` → `/app/data`

The DAG uses `DockerOperator` with:
- `image: semt-pipeline:latest` (override with `--docker-image`)
- `network: app_network` (override with `--docker-network`)
- Mounts `/app/data` and `/app/scripts`

### Customizing the DAG (SemT Mode)

```bash
nb2scripts convert notebook.ipynb \
  --output-dir stack/scripts \
  --generate-dag \
  --dag-name my_pipeline \
  --docker-image mycompany/semt-runner:1.2.3 \
  --docker-network my_airflow_net \
  -v
```

### How Operation Detection Works (SemT Mode)

The generator scans code cells to detect SemT operations:

- **Load**: `pd.read_csv(...)`, `table_manager.add_table(...)`
- **Reconcile**: `reconciliation_manager.reconcile(...)`
- **Extend**: `extension_manager.extend_column(...)`
- **Download**: `utility.download_csv(...)`

It also extracts parameters (column name, reconciliator ID, extender ID, properties). For the load stage it extracts:

- `csv_file` from `read_csv(...)`
- `dataset_id` either from direct assignment (`dataset_id = "5"`) or from `get_input_with_default(..., "5")`
- `table_name` either from direct assignment or `get_input_with_default(..., "my_table")`; if not found, derived from the CSV filename.

### SemT Environment Variables

| Variable | Description |
|---|---|
| `API_BASE_URL` | Backend API base (e.g. `http://node-server-api:3003`) |
| `API_USERNAME` / `API_PASSWORD` | Backend credentials |
| `DATASET_ID` | Default dataset ID (e.g. `"5"`) |
| `DATA_DIR` | Local directory for JSON state files (mounted into containers as `/app/data`) |
| `RUN_ID` | Isolates runs in separate subfolders under `DATA_DIR` |
| `INPUT_FILE_PATH` | CSV path for stage 1 |
| `INPUT_JSON_PATH` | JSON state path from previous stage (stages 2..N) |
| `TABLE_NAME` | Optional override for the load stage if not derived from CSV filename |

### SemT CLI Reference

```bash
# Convert
nb2scripts convert NOTEBOOK.ipynb \
  --output-dir scripts \
  [--max-scripts N] \
  [--generate-dag] \
  [--dag-name NAME] \
  [--docker-image IMAGE] \
  [--docker-network NET] \
  [-v]

# Scaffold
nb2scripts init-env --target stack

# Stack management
nb2scripts stack up   --target stack
nb2scripts stack down --target stack
```

---

## General Pipeline Mode

General Pipeline Mode converts any data pipeline notebook — not just SemT notebooks — into a structured, multi-stage Airflow pipeline. It uses an LLM to generate the `run()` function body for each stage, guided by a formal role vocabulary, and delivers results via a REST API and optional Streamlit web UI.

### How It Works

**1. Parse**

The notebook is parsed into `CellUnit` objects using nbformat and Python's AST module. Each `CellUnit` carries structured metadata: extracted imports, function calls, defined and referenced variable names, an IO boundary flag (marks cells that read from or write to external systems), and a `requires_review` flag for cells that need human attention.

**2. Group**

Cells are grouped into `StageGroup` objects through a four-step pipeline:

- **`PreambleAbsorber`** runs a two-pass scan. Pass 1 marks cells whose entire content is imports, constant assignments, or docstrings as preamble (these become shared boilerplate injected into every stage script). Pass 2 extracts leading import blocks from mixed cells — so `import pandas as pd` at the top of a single large cell still becomes available to all stages even though the cell also contains business logic.
- **`IntraCellSplitter`** uses AST analysis to split large single cells at natural phase boundaries: section-header comments (`# --- Load data ---`, `# Step 1`), IO-type transitions (a read call followed by a write call), and clean variable handoffs (where one set of statements defines variables only consumed by the next). Guardrails prevent micro-splitting: each sub-cell must have at least 3 statements, at most 4 splits per pass, and dependency-safety checks ensure adjacent definition/use pairs are never separated.
- **`BoundaryDetector`** enforces stage boundaries at IO-type transitions between cells (each external read starts a new stage; each external write ends one).
- **`Grouper`** combines all of the above into a final ordered list of `StageGroup` objects, each with a list of constituent cells and an extracted preamble.

**3. Classify**

Each `StageGroup` is assigned a `StepRole` from the vocabulary. A heuristic classifier handles clear-cut cases using fast rule matching. The LLM classifier resolves ambiguous cases where signals conflict (for example, a cell that both reads and writes, making it unclear whether it is an extract or a load).

**4. Generate**

The `ScriptGenerator` asks the LLM to fill only the `run()` body — a single function inside an otherwise deterministic scaffold. If the output doesn't compile, a four-step repair chain attempts to fix it before falling back to a safe exec-based stub that correctly loads the DataFrame from state, runs the notebook code, and passes state to the next stage.

**5. Serve**

Results are delivered via FastAPI (async job model with persistent `JobStore`) and optionally through a Streamlit web UI with drag-and-drop upload, live progress, and one-click zip download.

### Role Vocabulary

The vocabulary (`pipeline_component_vocabulary.json`) defines 22 primary roles across 8 families using a dot-separated namespace:

| Family | Primary Roles |
|---|---|
| `data_movement` | `extract`, `load`, `stage` |
| `data_processing` | `transform`, `aggregate`, `split`, `merge` |
| `entity_resolution` | `reconcile`, `deduplicate` |
| `data_enrichment` | `lookup`, `derive` |
| `data_quality` | `check`, `profile`, `contract` |
| `control_flow` | `sensor`, `orchestrate` |
| `operations` | `notify`, `housekeeping`, `setup` |
| `other` | `unknown` |

Each stage receives a primary role (e.g. `data_movement.extract`), optional secondary roles (e.g. a transform stage that also performs `data_quality.check`), and modifiers (`language`, `interaction`, `execution_context`, `risk`). Ambiguity rules fire when a stage has conflicting signals and flag it for human review.

### The Scaffold Contract

The generated scaffold is fixed and never LLM-generated. Only the `run()` body changes:

```python
# ---------------------------------------------------------------------------
# run() — generated from notebook cells ['cell_abc_sub01']
# Only this function is LLM-generated; everything above and below is fixed.
# ---------------------------------------------------------------------------
def run(state: dict) -> dict:
    # ← LLM fills this body only
    ...
    return state
```

The scaffold handles logging setup, environment variable reading, state I/O via `PipelineFileManager`, compile-time validation, and the Airflow XCom push (`print(output_path)`). This means a corrupted or missing `run()` body can always be replaced without touching anything else.

### LLM Repair Chain

When the LLM returns code that does not compile, the generator attempts four repairs in order before falling back to the exec stub:

1. **Normalise**: strip markdown fences, unwrap `def run(...)` wrappers, re-indent using minimum-indent detection (preserves relative nesting of nested blocks).
2. **Add missing return**: append `return state` if absent.
3. **Flatten**: strip all indentation and re-add exactly 4 spaces (last resort — can damage nested blocks).
4. **Exec stub**: execute the sanitized notebook code via `exec()` with a self-contained namespace that includes `pd`, `np`, `Optional`, `Dict`, and the correct DataFrame reload from `state['output_file_path']`. The stub prefers `df_final` over `df_cities` when saving back to state (preserving column selection steps).

### Requirements Inference

`RequirementsInferrer` resolves import names to PyPI package names in two passes:

1. **Map-based** (deterministic): `import_to_pypi_map.json` covers 120+ cases where the import name differs from the package name (`cv2` → `opencv-python`, `sklearn` → `scikit-learn`, `PIL` → `Pillow`, etc.). Standard library modules map to `null` and are silently excluded.
2. **LLM fallback** (optional): for imports not in the map, the LLM is queried once per unique unknown. Pass `None` for the LLM client to skip this pass entirely.

### Installation (General Pipeline Mode)

```bash
uv venv && source .venv/bin/activate
uv pip install -e ".[api]"

# For the Streamlit UI
pip install streamlit httpx
```

### Configuration

Create a `.env` file or export variables:

```bash
# LLM backend (any OpenAI-compatible endpoint)
LLM_API_KEY="your-key"
LLM_BASE_URL="https://api.deepinfra.com/v1/openai"
LLM_MODEL="Qwen/Qwen2.5-72B-Instruct"

# Service
WORK_DIR="./work"
API_TITLE="DAG-Builder API"
API_PREFIX="/api/v1"

# Generation
INCLUDE_SCAFFOLD_DEPS="true"
ENABLE_SEMT_SUBPROCESS="true"
```

Any OpenAI-compatible backend works: OpenAI, Azure OpenAI, Ollama, DeepInfra, etc.

### Usage

Start the API server:

```bash
set -a && source .env && set +a
dagbuilder serve
```

Start the Streamlit UI (optional):

```bash
streamlit run streamlit_app.py
```

Convert via API directly:

```bash
# Async (recommended for large notebooks)
curl -X POST http://localhost:8000/api/v1/convert \
  -F "file=@notebook.ipynb" \
  -F "dag_name=my_pipeline"

# Sync (blocks until complete, returns result immediately)
curl -X POST "http://localhost:8000/api/v1/convert?sync=true" \
  -F "file=@notebook.ipynb" \
  -F "dag_name=my_pipeline"
```

### API Reference

| Endpoint | Method | Description |
|---|---|---|
| `/health` | GET | Service health and version |
| `/api/v1/convert` | POST | Submit notebook for conversion (sync or async) |
| `/api/v1/jobs/{id}/status` | GET | Poll progress (0.0–1.0) and current stage message |
| `/api/v1/jobs/{id}/result` | GET | Retrieve full conversion artifacts |
| `/api/v1/jobs/{id}/download` | GET | Download zip archive of all outputs |

Job records are persisted to `work/job_records/` and survive server restarts. Jobs that were `queued` or `running` at restart are marked `failed` with a descriptive message.

### What Gets Generated (General Pipeline Mode)

**Stage scripts (`scripts/`)**
- `stage01_extract.py`, `stage02_lookup.py`, `stage03_load.py`, etc. — one per `StageGroup`
- Each script: fixed scaffold (logging, env vars, state I/O) wrapping an LLM-generated `run()` body
- `utils/file_utils.py`: `PipelineFileManager` — saves and loads JSON state under `DATA_DIR/RUN_ID`
- `requirements.txt`: inferred from notebook imports via the two-pass resolver

**Airflow DAG (`dags/`)**
- Uses `PythonOperator` (not `DockerOperator`) — each stage script runs as a subprocess
- A `find_input_file` task discovers the most recent CSV in `DATA_DIR`
- Linear dependency chain: `find_input >> stage_01 >> stage_02 >> ...`
- State passed via `INPUT_JSON_PATH` environment variable and Airflow XCom

**Pipeline spec and warnings**
- `pipeline_spec.json`: machine-readable `PipelineSpec` — all stages, roles, warnings, metadata
- `warnings.json`: structured `WarningItem` objects with rule ID, stage, description, and suggested action

### General Pipeline Environment Variables

| Variable | Description |
|---|---|
| `LLM_API_KEY` | API key for the LLM backend |
| `LLM_BASE_URL` | OpenAI-compatible endpoint URL |
| `LLM_MODEL` | Model identifier |
| `WORK_DIR` | Root directory for job outputs (default: `./work`) |
| `DATA_DIR` | Runtime data directory for stage scripts (default: `/app/data`) |
| `RUN_ID` | Set per-run; isolates stage outputs in subdirectories |
| `INPUT_FILE_PATH` | CSV path injected into stage 1 |
| `INPUT_JSON_PATH` | State JSON path injected into stages 2..N |

### General Pipeline CLI Reference

```bash
dagbuilder serve \
  [--host 0.0.0.0] \
  [--port 8000] \
  [--reload / --no-reload] \
  [--work-dir work]
```

---

## Output Directory Structure

```
work/
├── uploads/
│   └── notebook.ipynb
└── jobs/
    └── <job_id>/
        ├── scripts/
        │   ├── __init__.py
        │   ├── stage01_extract.py
        │   ├── stage02_lookup.py
        │   ├── stage03_load.py
        │   └── utils/
        │       ├── __init__.py
        │       └── file_utils.py
        ├── dags/
        │   └── pipeline.py
        ├── requirements.txt
        ├── pipeline_spec.json
        └── warnings.json
```

---

## Troubleshooting

**`TOML parse error for pyproject.toml`**
`pyproject.toml` must be valid TOML starting with `[build-system]`. Remove any prose at the top.

**`ImportError: cannot import name PipelineFileManager`**
Ensure you regenerated scripts after updating templates. Confirm `scripts/__init__.py` and `scripts/utils/__init__.py` exist — `writer.create_support_files` creates them. The scaffold includes a `sys.path` patch so imports work from any working directory.

**`Boolean rendering shows deduplicate = false` (invalid Python, SemT mode)**
Update both `templates/operations/reconcile.j2` and `templates/operations/extend.j2` to use:
```jinja2
deduplicate = {{ 'True' if (params.deduplicate | default(false)) else 'False' }}
```
Delete old scripts and re-run the generator.

**`DAG dependencies appear commented out / on one line` (SemT mode)**
Use the updated `dag_template.j2` with explicit newlines and no trimmed Jinja blocks where dependencies are printed.

**`NameError: name 'pd' is not defined` in a generated stage script (General Pipeline mode)**
The scaffold template `script_scaffold.j2` must include `import pandas as pd` unconditionally in the preamble block. If you see this with a current script, re-run the conversion — older generated scripts may have been created before this fix.

**`KeyError: 'processed_data_path'` in a stage script (General Pipeline mode)**
All stages use the canonical key `output_file_path` for the DataFrame path. Re-run the conversion to get scripts generated by the current version.

**`LLM body does not compile — using fallback execution stub` (General Pipeline mode)**
This is a warning, not a failure. The exec stub runs the sanitized notebook code directly and passes state correctly. The `run()` body is marked with a `TODO` comment so you know to review it. Check `warnings.json` for per-stage details.

**`uvicorn` crashes with `NotImplementedError: Non-relative patterns are unsupported` (General Pipeline mode)**
Occurs on Python 3.10 when `reload_excludes` receives absolute paths. The current `dagbuilder serve` uses `reload_dirs=["src"]` to avoid this entirely. Ensure you are on the latest version.

**`Airflow DockerOperator errors — Cannot connect to Docker` (SemT mode)**
Ensure `/var/run/docker.sock` is mounted into Airflow containers (configured in `docker-compose.airflow.yml`).

**`Backend errors — node-server-api not reachable` (SemT mode)**
Confirm `node-server-api` is healthy at `http://localhost:3003/api/`. Check credentials — the default seed is `test`/`test`.

**`404` for a completed job after server restart (General Pipeline mode)**
Job records are now persisted to `work/job_records/`. If you are on an older version without persistent `JobStore`, upgrade and re-run.

---

## Developer Guide

Install with dev dependencies:

```bash
uv venv && source .venv/bin/activate
uv pip install -e ".[dev]"
```

Format and test:

```bash
black src
autopep8 -r --in-place src
pytest tests/
pytest tests/api -v    # API-specific tests
```

### Project Layout

```
src/
├── dagbuilder/                        # General Pipeline Mode
│   ├── api/
│   │   ├── main.py                    # FastAPI app factory
│   │   ├── config.py                  # Settings (LLM, work dir, etc.)
│   │   ├── routes/                    # convert, jobs, download endpoints
│   │   └── services/                  # JobStore, converter orchestration, worker
│   ├── core/
│   │   ├── models.py                  # CellUnit, StageGroup, PipelineSpec, StepRole
│   │   ├── enums.py                   # RoleLabel, JobStatus, etc.
│   │   └── exceptions.py
│   ├── parsing/
│   │   └── ast_utils.py               # is_preamble_only, extract_function_calls, etc.
│   ├── grouping/
│   │   ├── preamble_absorber.py       # Two-pass import extraction
│   │   ├── intra_cell_splitter.py     # AST-based phase boundary detection
│   │   ├── boundary_detector.py       # IO-type inter-cell boundary detection
│   │   ├── dependency_graph.py        # Variable-level cross-cell dependency tracking
│   │   └── grouper.py                 # Orchestrates the full grouping pipeline
│   ├── classification/                # Vocabulary-grounded role classification
│   ├── generation/
│   │   ├── sanitizer.py               # Strip %magic, !shell, display(), get_ipython()
│   │   ├── code_repair.py             # LLM output normalisation + four-step repair chain
│   │   ├── script_generator.py        # run() body generation + exec stub fallback
│   │   ├── dag_generator.py           # PythonOperator DAG rendering
│   │   └── requirements_inferrer.py   # Two-pass PyPI name resolution
│   ├── vocabulary/
│   │   ├── pipeline_component_vocabulary.json   # 22 primary roles, 8 families
│   │   └── import_to_pypi_map.json              # 120+ import → PyPI mappings
│   ├── templates/
│   │   ├── script_scaffold.j2                   # Fixed stage script wrapper
│   │   ├── dag_python_operator.j2               # PythonOperator DAG template
│   │   └── task_body/                           # Role-specific LLM prompt hints
│   └── cli.py                         # dagbuilder serve command
│
├── nb2scripts/                        # SemT Mode
│   ├── cli.py                         # nb2scripts / semt-dag-builder CLI
│   ├── loader.py                      # Notebook loader
│   ├── classifier.py                  # SemT operation classifier
│   ├── param_extractor.py             # Parameter extractor (get_input_with_default)
│   ├── renderer.py                    # Jinja2 rendering
│   ├── writer.py                      # Script + support file writer
│   ├── dag_generator.py               # DockerOperator DAG renderer
│   ├── templates/                     # SemT-specific script + DAG templates
│   └── runtime_templates/             # Docker Compose + Dockerfiles + .env.example
│
streamlit_app.py                       # General Pipeline Mode web UI
```

Packaging data files — ensure `pyproject.toml` includes:

```toml
[tool.setuptools.package-data]
nb2scripts = [
  "templates/*.j2",
  "templates/operations/*.j2",
  "runtime_templates/*"
]
```

---

## FAQ

**Do I need to choose one mode?**
No. Both modes are installed together. Use `nb2scripts convert` for SemT notebooks and `dagbuilder serve` (with the Streamlit UI or directly via the API) for everything else.

**Do I need `semt_py` installed?**
Not for generation in either mode. The SemT mode writes a `requirements.txt` that installs `semt-py` at runtime in the runner image. General Pipeline mode has no dependency on `semt_py` at all.

**Which LLM backends does General Pipeline Mode support?**
Any OpenAI-compatible endpoint. The default configuration uses DeepInfra with `Qwen/Qwen2.5-72B-Instruct`, but you can point it at OpenAI, Azure OpenAI, Ollama, or any other compatible backend via `LLM_BASE_URL` and `LLM_MODEL`.

**What happens if the LLM fails to generate valid code?**
The four-step repair chain attempts to fix the output. If all repairs fail, a safe exec-based stub is used that correctly loads the DataFrame from state, runs the sanitized notebook code, and passes state to the next stage. The stub is marked with a `TODO` comment so you know to review it.

**How does the pipeline pass data between stages?**
Via `PipelineFileManager` (`scripts/utils/file_utils.py`). Each stage saves its output DataFrame as a parquet file under `DATA_DIR/RUN_ID/` and stores the path in `state['output_file_path']`. The path is printed to stdout for Airflow XCom pickup. In SemT mode, you can also push directly to the backend and fetch the full table JSON again via `TableManager` if desired.

**Can I change the stage order or split points?**
In SemT mode, grouping is deterministic based on detected operations — rename scripts after generation if needed and update the DAG accordingly. In General Pipeline mode, stage boundaries are determined by the grouping layer. You can adjust the tuning constants in `intra_cell_splitter.py` (`MIN_CELL_STMTS`, `MIN_CLUSTER_STMTS`, `MAX_SPLITS`) or manually edit the generated scripts.

**Where should I put my CSV input?**
SemT mode with the local stack: put it in `stack/data/`. The `find_input_file` task looks for the most recent `*.csv` in `/app/data` (mapped to `stack/data`). General Pipeline mode: set `DATA_DIR` and place the file there, or use the Streamlit UI to upload it directly.

**Can I use the General Pipeline API without the Streamlit UI?**
Yes — the FastAPI service is a standalone REST API. Any HTTP client can use `/api/v1/convert`, `/jobs/{id}/status`, and `/jobs/{id}/download` directly.

---

## License

MIT. See LICENSE.

## Acknowledgements

- **semt_py**: The underlying library used by SemT mode generated scripts to call the backend.
- **Airflow**: Orchestrates stage scripts via `DockerOperator` (SemT) or `PythonOperator` (General Pipeline).
- **Jinja2**: Deterministic templating for scripts and DAGs in both modes.
- **Qwen / DeepInfra**: Default LLM backend for General Pipeline Mode.

## Issues / Contributing

File issues or feature requests at:
https://github.com/aliduabubakari/SemT-dag-builder/issues

Contributions are welcome: fork, branch, make changes, and open a PR.
