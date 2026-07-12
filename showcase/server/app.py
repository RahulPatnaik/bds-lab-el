"""
DistCF-SOFA showcase backend.

Serves the built React frontend and exposes a tiny API that can actually
re-run the pipeline (mini mode, local file:// HDFS) and stream per-stage
progress to the browser over Server-Sent Events.

Endpoints
---------
POST /api/run        -> start a run in a background thread (409 if one is live)
GET  /api/stream     -> SSE stream of run events (stage started/done, log lines)
GET  /api/results    -> latest parsed metrics as JSON
GET  /api/status     -> current run state (idle / running / done / error)
GET  /api/download   -> latest results as a multi-sheet .xlsx workbook
"""
from __future__ import annotations

import glob
import io
import json
import os
import queue
import subprocess
import threading
import time
from pathlib import Path

from flask import Flask, Response, jsonify, request, send_file, send_from_directory

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
HERE = Path(__file__).resolve().parent            # showcase/server
SHOWCASE = HERE.parent                            # showcase
PROJECT = SHOWCASE.parent                         # bds-lab-el (pipeline root)
FRONTEND_DIST = SHOWCASE / "frontend" / "dist"    # built React app

# Local "HDFS" — a plain directory Spark reads/writes via file://
WORK_DIR = Path(os.environ.get("SHOWCASE_WORK", "/tmp/distcf_showcase/sepsis"))
HDFS_ROOT = f"file://{WORK_DIR}"

PY_FILES = "utils/sofa_udfs.py,utils/hdfs_io.py,utils/__init__.py,utils/rl_utils.py"

# The pipeline stages, in order. `spark` marks a spark-submit stage.
STAGES = [
    {"id": "extract", "label": "Extract cohort",       "cmd": ["python", "extract_mimic.py", "--mini"], "spark": False},
    {"id": "stage1",  "label": "SOFA scoring",         "script": "stage1_sofa_scoring.py",  "args": []},
    {"id": "stage2",  "label": "Propensity + IPTW",    "script": "stage2_propensity.py",    "args": []},
    {"id": "stage3",  "label": "Counterfactual",       "script": "stage3_counterfactual.py","args": ["--n-mc-rollouts", "10", "--horizon-hours", "72"]},
    {"id": "stage4",  "label": "Federated SARSA(λ)",   "script": "stage4_sarsa_rl.py",      "args": []},
    {"id": "stage5",  "label": "Evaluation",           "script": "stage5_evaluation.py",    "args": []},
]

# ---------------------------------------------------------------------------
# Run state (single global run at a time — this is a demo, not a job queue)
# ---------------------------------------------------------------------------
_lock = threading.Lock()
_state = {"status": "idle", "current": None, "started": None, "error": None}
_subscribers: list[queue.Queue] = []


def _broadcast(event: dict) -> None:
    """Push an event to every open SSE stream."""
    dead = []
    for q in _subscribers:
        try:
            q.put_nowait(event)
        except Exception:
            dead.append(q)
    for q in dead:
        _subscribers.remove(q)


def _spark_cmd(stage: dict) -> list[str]:
    return [
        "spark-submit", "--master", "local[2]", "--driver-memory", "3G",
        "--conf", "spark.sql.session.timeZone=UTC",
        "--py-files", PY_FILES,
        stage["script"], *stage.get("args", []),
    ]


def _run_pipeline() -> None:
    """Execute every stage in sequence, broadcasting progress."""
    env = os.environ.copy()
    env["HDFS_ROOT"] = HDFS_ROOT
    import sys
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable

    WORK_DIR.mkdir(parents=True, exist_ok=True)

    try:
        for stage in STAGES:
            sid = stage["id"]
            with _lock:
                _state["current"] = sid
            _broadcast({"type": "stage_start", "id": sid, "label": stage["label"]})

            # extract writes CSVs to /tmp/mimic_export; copy them into WORK_DIR/raw
            if sid == "extract":
                cmd = stage["cmd"]
            else:
                cmd = _spark_cmd(stage)

            proc = subprocess.Popen(
                cmd, cwd=str(PROJECT), env=env,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, bufsize=1,
            )
            for line in proc.stdout:  # stream a few meaningful log lines
                line = line.rstrip()
                if line and not line.startswith(("25/", "24/", "26/", "WARN", "INFO")) \
                        and "log4j" not in line and "SLF4J" not in line:
                    _broadcast({"type": "log", "id": sid, "line": line[:200]})
            proc.wait()

            if proc.returncode != 0:
                raise RuntimeError(f"{sid} exited with code {proc.returncode}")

            # after extract, seed the local raw dir so spark stages can read it
            if sid == "extract":
                raw = WORK_DIR / "raw"
                raw.mkdir(parents=True, exist_ok=True)
                for name in ("sepsis_cohort.csv", "hourly_vitals.csv", "treatments.csv"):
                    src = Path("/tmp/mimic_export") / name
                    if src.exists():
                        (raw / name).write_bytes(src.read_bytes())

            _broadcast({"type": "stage_done", "id": sid})

        with _lock:
            _state.update(status="done", current=None)
        _broadcast({"type": "run_done", "results": _load_results()})

    except Exception as exc:  # noqa: BLE001 — surface any failure to the UI
        with _lock:
            _state.update(status="error", error=str(exc), current=None)
        _broadcast({"type": "run_error", "error": str(exc)})


# ---------------------------------------------------------------------------
# Results parsing
# ---------------------------------------------------------------------------
def _load_results() -> dict:
    """Read the evaluation report + parquet aggregates into a JSON payload."""
    out: dict = {"available": False}
    try:
        import pandas as pd

        rep_files = glob.glob(str(WORK_DIR / "results" / "*.csv"))
        if not rep_files:
            return out
        rep = pd.read_csv(rep_files[0])
        out["report"] = {r.metric: round(float(r.value), 4) for r in rep.itertuples()}

        sofa = pd.read_parquet(str(WORK_DIR / "sofa"))
        out["n_stays"] = int(sofa["stay_id"].nunique())
        out["n_rows"] = int(len(sofa))
        out["mean_sofa"] = round(float(sofa["sofa_total"].mean()), 3)
        out["frac_sepsis"] = round(
            float(sofa.groupby("stay_id")["sepsis_onset"].max().mean()), 3
        )
        icu = sofa.groupby("icu_type", observed=True)["stay_id"].nunique()
        out["icu"] = [{"name": k, "n": int(v)} for k, v in
                      icu.sort_values(ascending=False).items()]

        cf = pd.read_parquet(str(WORK_DIR / "cf_outcomes"))
        counts = cf["best_strategy"].value_counts()
        out["strategy"] = [{"key": k, "n": int(v)} for k, v in counts.items()]

        out["available"] = True
    except Exception as exc:  # noqa: BLE001
        out["error"] = str(exc)
    return out


# ---------------------------------------------------------------------------
# Flask app
# ---------------------------------------------------------------------------
app = Flask(__name__, static_folder=None)


@app.post("/api/run")
def api_run():
    with _lock:
        if _state["status"] == "running":
            return jsonify({"error": "a run is already in progress"}), 409
        _state.update(status="running", current=None, started=time.time(), error=None)
    threading.Thread(target=_run_pipeline, daemon=True).start()
    return jsonify({"status": "started", "stages": [s["id"] for s in STAGES]})


@app.get("/api/status")
def api_status():
    with _lock:
        return jsonify(dict(_state))


@app.get("/api/results")
def api_results():
    return jsonify(_load_results())


@app.get("/api/download")
def api_download():
    """Bundle the latest run into a multi-sheet .xlsx and stream it back."""
    import pandas as pd

    res = _load_results()
    if not res.get("available"):
        return jsonify({"error": "no results yet — run the pipeline first"}), 404

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as xl:
        # Sheet 1: the 11 evaluation metrics
        pd.DataFrame(
            [{"metric": k, "value": v} for k, v in res["report"].items()]
        ).to_excel(xl, sheet_name="Evaluation report", index=False)

        # Sheet 2: cohort summary
        pd.DataFrame([
            {"field": "stays", "value": res.get("n_stays")},
            {"field": "patient_hours", "value": res.get("n_rows")},
            {"field": "mean_sofa_total", "value": res.get("mean_sofa")},
            {"field": "frac_sepsis_onset", "value": res.get("frac_sepsis")},
        ]).to_excel(xl, sheet_name="Cohort", index=False)

        # Sheet 3: optimal strategy per stay
        pd.DataFrame(res.get("strategy", [])).rename(
            columns={"key": "strategy", "n": "stays"}
        ).to_excel(xl, sheet_name="Strategy split", index=False)

        # Sheet 4: ICU partitions
        pd.DataFrame(res.get("icu", [])).rename(
            columns={"name": "icu_type", "n": "stays"}
        ).to_excel(xl, sheet_name="ICU partitions", index=False)

    buf.seek(0)
    return send_file(
        buf,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        as_attachment=True,
        download_name="distcf_sofa_results.xlsx",
    )


@app.get("/api/stream")
def api_stream():
    q: queue.Queue = queue.Queue(maxsize=1000)
    _subscribers.append(q)

    def gen():
        # replay current status so a late subscriber isn't blank
        yield _sse({"type": "hello", "status": _state["status"], "current": _state["current"]})
        try:
            while True:
                try:
                    event = q.get(timeout=15)
                    yield _sse(event)
                except queue.Empty:
                    yield ": keepalive\n\n"  # comment frame keeps the connection open
        finally:
            if q in _subscribers:
                _subscribers.remove(q)

    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


def _sse(obj: dict) -> str:
    return f"data: {json.dumps(obj)}\n\n"


# ---- serve the built React app -------------------------------------------
@app.get("/")
def index():
    if (FRONTEND_DIST / "index.html").exists():
        return send_from_directory(FRONTEND_DIST, "index.html")
    return (
        "<h1>Frontend not built</h1>"
        "<p>Run <code>npm install &amp;&amp; npm run build</code> in "
        "<code>showcase/frontend</code>, then reload.</p>", 200,
    )


@app.get("/<path:path>")
def assets(path):
    if (FRONTEND_DIST / path).exists():
        return send_from_directory(FRONTEND_DIST, path)
    return send_from_directory(FRONTEND_DIST, "index.html")


if __name__ == "__main__":
    print(f"[showcase] project root : {PROJECT}")
    print(f"[showcase] work dir      : {WORK_DIR}")
    print(f"[showcase] frontend dist : {FRONTEND_DIST}  (exists={FRONTEND_DIST.exists()})")
    # threaded=True so the SSE stream and a run thread can coexist with requests
    app.run(host="127.0.0.1", port=8777, threaded=True, debug=False)
