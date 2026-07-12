# DistCF-SOFA — Showcase UI

An interactive dashboard for the DistCF-SOFA pipeline. A **React + React Flow**
frontend renders the six-stage pipeline graph and the evaluation metrics; a small
**Flask** backend can actually re-run the whole pipeline on a synthetic cohort and
streams per-stage progress to the browser live.

```
showcase/
├── server/app.py        Flask API + serves the built frontend
├── frontend/            Vite + React app (React Flow pipeline graph)
│   └── src/App.jsx, PipelineFlow.jsx, styles.css
├── _legacy_static/      the original zero-dependency static version (kept for reference)
└── README.md
```

## Prerequisites

Already present on this machine — listed so the setup is reproducible elsewhere:

- **Python 3.11+** with `pyspark`, `pandas`, `numpy`, `scikit-learn`, `pyarrow`, `flask`
- **Java 17** (Spark runtime)
- **`spark-submit`** on `PATH`
- **Node 18+ / npm** (to build the frontend)

No Hadoop cluster is needed — the backend points Spark at a local `file://`
directory instead of HDFS (`SHOWCASE_WORK`, default `/tmp/distcf_showcase/sepsis`).

## Run it

### Quickest: one command

From the pipeline root (`bds-lab-el/`):

```bash
./start.sh             # builds the frontend + starts the backend on :8777
```

Open **http://127.0.0.1:8777**. Ctrl+C stops everything. First run installs the
frontend dependencies automatically. For hot-reload development, use
`./start.sh --dev` and open the Vite URL it prints (:5173).

### Or step by step

**1. Build the frontend** (once, or after any UI change)

```bash
cd showcase/frontend
npm install
npm run build          # emits showcase/frontend/dist/
```

**2. Start the backend**

```bash
cd showcase/server
python3 app.py         # serves everything on http://127.0.0.1:8777
```

Open **http://127.0.0.1:8777** and click **Run pipeline**. Each stage node lights
up as it finishes (amber = running, green = done), the connecting edges animate as
data flows, and when the run completes the metric cards refresh from the new
`evaluation_report.csv`. Press **↻ Reset & re-run** to do it all again from scratch.

A mini run takes roughly **60–120 s** (500 synthetic patients, `spark-submit`
per stage).

Once a run has finished, **⬇ Excel** (top bar) downloads the results as a
multi-sheet `.xlsx` workbook — the evaluation metrics, cohort summary, optimal
strategy split, and ICU partitions. The button stays disabled until results exist.

### Frontend dev mode (optional, hot reload)

Run the backend as above, then in a second terminal:

```bash
cd showcase/frontend
npm run dev            # Vite dev server on http://127.0.0.1:5173
```

Vite proxies `/api/*` to the Flask backend on :8777, so the UI hot-reloads while
the real API still drives it. Open the **5173** URL for development.

## How the button actually runs the pipeline

```
Browser ──POST /api/run──► Flask starts a background thread
        ◄──GET /api/stream (SSE)── stage_start / stage_done / log / run_done
        ◄──── run_done carries the fresh metrics inline ────
```

The backend runs each stage exactly as the CLI does — `extract_mimic.py --mini`
then `spark-submit` for stages 1–5 — with `HDFS_ROOT` set to the local `file://`
work dir. `server/app.py:_load_results()` parses the output Parquet + the
evaluation CSV into the JSON the dashboard renders.

## API reference

| Method | Path           | Purpose                                        |
|--------|----------------|------------------------------------------------|
| POST   | `/api/run`     | Start a run (409 if one is already in progress)|
| GET    | `/api/stream`  | Server-Sent Events: live per-stage progress    |
| GET    | `/api/results` | Latest parsed metrics as JSON                  |
| GET    | `/api/status`  | Current run state (idle / running / done / error)|
| GET    | `/api/download`| Latest results as a multi-sheet `.xlsx` workbook|

## Where the numbers come from

Every figure is computed by a real `run_pipeline` execution on a **synthetic**
500-patient cohort. They are pipeline-validation values, **not clinical
findings**. The synthetic fallback triggers automatically because MIMIC-IV
PostgreSQL isn't reachable here.
