import React, { useCallback, useEffect, useRef, useState } from "react";
import PipelineFlow, { STAGES } from "./PipelineFlow.jsx";

/* Strategy palette (keys match cf_outcomes best_strategy values). */
const STRAT_META = {
  early_vasopressor: { label: "Early vasopressor", color: "#4cc9f0" },
  fluid_restrict_5L: { label: "Fluid restrict 5L", color: "#7ee787" },
  standard_care: { label: "Standard care", color: "#5a6472" },
  fluid_liberal: { label: "Fluid liberal", color: "#f0b429" },
  fluid_restrict_3L: { label: "Fluid restrict 3L", color: "#a78bfa" },
};

const idleStates = () =>
  STAGES.reduce((acc, s) => ((acc[s.id] = "idle"), acc), {});

export default function App() {
  const [results, setResults] = useState(null);
  const [stageStates, setStageStates] = useState(idleStates);
  const [running, setRunning] = useState(false);
  const [log, setLog] = useState([]);
  const [error, setError] = useState(null);
  const esRef = useRef(null);
  const logRef = useRef(null);

  // Load whatever results already exist on first mount.
  useEffect(() => {
    fetch("/api/results")
      .then((r) => r.json())
      .then((d) => d.available && setResults(d))
      .catch(() => {});
  }, []);

  useEffect(() => {
    if (logRef.current) logRef.current.scrollTop = logRef.current.scrollHeight;
  }, [log]);

  const openStream = useCallback(() => {
    if (esRef.current) esRef.current.close();
    const es = new EventSource("/api/stream");
    esRef.current = es;
    es.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);
      switch (msg.type) {
        case "stage_start":
          setStageStates((s) => ({ ...s, [msg.id]: "running" }));
          setLog((l) => [...l, `▶ ${msg.label}`]);
          break;
        case "stage_done":
          setStageStates((s) => ({ ...s, [msg.id]: "done" }));
          break;
        case "log":
          setLog((l) => [...l.slice(-140), msg.line]);
          break;
        case "run_done":
          setRunning(false);
          if (msg.results?.available) setResults(msg.results);
          setLog((l) => [...l, "✓ run complete"]);
          es.close();
          break;
        case "run_error":
          setRunning(false);
          setError(msg.error);
          setStageStates((s) => {
            const next = { ...s };
            for (const k in next) if (next[k] === "running") next[k] = "error";
            return next;
          });
          es.close();
          break;
        default:
          break;
      }
    };
    es.onerror = () => {
      /* Flask keepalives handle idle; only surface if we weren't mid-run */
    };
  }, []);

  const startRun = useCallback(async () => {
    setError(null);
    setLog([]);
    setStageStates(idleStates());
    setRunning(true);
    try {
      const res = await fetch("/api/run", { method: "POST" });
      if (res.status === 409) {
        setLog((l) => [...l, "a run is already in progress"]);
      }
      openStream();
    } catch (e) {
      setRunning(false);
      setError(String(e));
    }
  }, [openStream]);

  const report = results?.report || {};
  const pct = (v) => (v == null ? "—" : (v * 100).toFixed(1) + "%");
  const num = (v, d = 2) => (v == null ? "—" : v.toFixed(d));

  return (
    <div className="app">
      <div className="scanline" aria-hidden="true" />

      <header className="topbar">
        <div className="brand">
          <span className={`pulse-dot ${running ? "live" : ""}`} />
          <span className="brand-name">DistCF‑SOFA</span>
          <span className="brand-sub">ICU policy monitor</span>
        </div>
        <div className="controls">
          <span className="run-tag">
            {running ? "RUNNING" : results ? "READY" : "NO DATA"}
          </span>
          <a
            className={`btn btn-ghost ${results && !running ? "" : "is-disabled"}`}
            href="/api/download"
            aria-disabled={!results || running}
            onClick={(e) => {
              if (!results || running) e.preventDefault();
            }}
          >
            ⬇ Excel
          </a>
          <button className="btn" onClick={startRun} disabled={running}>
            {running ? "running…" : results ? "↻ Reset & re-run" : "▶ Run pipeline"}
          </button>
        </div>
      </header>

      <section className="hero">
        <div className="hero-copy">
          <p className="eyebrow">6-stage distributed pipeline · PySpark + React Flow</p>
          <h1>
            Counterfactual SOFA scoring &amp;<br />
            federated SARSA(λ), live.
          </h1>
          <p className="lede">
            Hit <strong>Run</strong> to re-execute the whole pipeline on a
            synthetic ICU cohort. Each stage lights up as it finishes, then the
            readout below refreshes from the new <code>evaluation_report.csv</code>.
          </p>
        </div>

        <div className="flow-panel">
          <div className="flow-head">
            <span className="mon-tag">PIPELINE GRAPH</span>
            <span className="mon-tag mut">HDFS handoff · file://</span>
          </div>
          <PipelineFlow stageStates={stageStates} />
          <div className="console" ref={logRef}>
            {log.length === 0 ? (
              <span className="console-idle">idle — press Run to begin</span>
            ) : (
              log.map((l, i) => <div key={i} className="console-line">{l}</div>)
            )}
          </div>
          {error && <div className="err-banner">Run failed: {error}</div>}
        </div>
      </section>

      <section className="metrics">
        <div className="section-head">
          <span className="sec-idx">B</span>
          <h2>Readout</h2>
          <p className="sec-note">
            {results
              ? `From the last run · ${results.n_stays} stays · ${results.n_rows?.toLocaleString()} patient-hours`
              : "Run the pipeline to populate metrics."}
          </p>
        </div>

        <div className="grid">
          <article className="card span2">
            <header className="card-h">
              <span className="card-t">Discounted policy value</span>
              <span className="card-u">higher = better</span>
            </header>
            <Bars
              rows={[
                { lab: "Observed (clinician)", v: report.policy_value_observed, cls: "green", max: report.policy_value_observed },
                { lab: "π* lower bound", v: report.policy_value_pi_star_lb, cls: "cyan", max: report.policy_value_observed },
              ]}
            />
          </article>

          <article className="card gauge-card">
            <header className="card-h"><span className="card-t">Action agreement</span></header>
            <Gauge value={report.action_agreement_rate} caption="π* vs observed" />
          </article>

          <Stat title="Variance reduction" sub="CF-IS vs IS" cls="green"
            value={pct(report.variance_reduction)} />

          <article className="card">
            <header className="card-h"><span className="card-t">Mortality estimate</span></header>
            <Twin a={{ n: pct(report.mortality_observed), l: "observed" }}
                  b={{ n: pct(report.mortality_pi_star_iptw), l: "π* IPTW", cls: "cyan" }} />
          </article>

          <Stat title="Sepsis-onset AUC" sub="propensity discrimination" cls="amber"
            value={num(report.auc_sepsis_onset, 3)} />

          <article className="card">
            <header className="card-h">
              <span className="card-t">Mean ΔSOFA (72h)</span>
              <span className="card-u">lower = better</span>
            </header>
            <Twin a={{ n: num(report.mean_delta_sofa_observed), l: "observed" }}
                  b={{ n: num(report.mean_delta_sofa_cf), l: "counterfactual", cls: "green" }} />
          </article>

          <article className="card span2">
            <header className="card-h">
              <span className="card-t">Optimal strategy per stay</span>
              <span className="card-u">n = {results?.n_stays ?? "—"}</span>
            </header>
            <StrategyBar strategy={results?.strategy} />
          </article>

          <article className="card span2">
            <header className="card-h">
              <span className="card-t">Cohort by ICU</span>
              <span className="card-u">federated partitions</span>
            </header>
            <IcuBars icu={results?.icu} />
          </article>
        </div>
      </section>

    </div>
  );
}

/* -------------------- small presentational pieces -------------------- */
function Bars({ rows }) {
  return (
    <div className="bars">
      {rows.map((r, i) => {
        const w = r.v != null && r.max ? Math.max(4, (r.v / r.max) * 100) : 0;
        return (
          <div className="bar-row" key={i}>
            <span className="bar-lab">{r.lab}</span>
            <div className="bar-track">
              <div className={`bar-fill ${r.cls}`} style={{ width: `${w}%` }} />
            </div>
            <span className="bar-val">{r.v == null ? "—" : r.v.toFixed(1)}</span>
          </div>
        );
      })}
    </div>
  );
}

function Gauge({ value, caption }) {
  const pct = value != null ? value * 100 : 0;
  return (
    <div className="gauge" style={{ "--pct": pct }}>
      <span className="gauge-num">{value == null ? "—" : pct.toFixed(1) + "%"}</span>
      <span className="gauge-cap">{caption}</span>
    </div>
  );
}

function Stat({ title, sub, cls, value }) {
  return (
    <article className="card">
      <header className="card-h"><span className="card-t">{title}</span></header>
      <div className={`big-stat ${cls}`}>{value}</div>
      <p className="stat-sub">{sub}</p>
    </article>
  );
}

function Twin({ a, b }) {
  return (
    <div className="twin">
      <div><span className={`twin-n ${a.cls || ""}`}>{a.n}</span><span className="twin-l">{a.l}</span></div>
      <div><span className={`twin-n ${b.cls || ""}`}>{b.n}</span><span className="twin-l">{b.l}</span></div>
    </div>
  );
}

function StrategyBar({ strategy }) {
  if (!strategy?.length) return <div className="empty">no data yet</div>;
  const total = strategy.reduce((a, s) => a + s.n, 0);
  return (
    <>
      <div className="strat">
        {strategy.map((s) => {
          const m = STRAT_META[s.key] || { color: "#5a6472", label: s.key };
          return (
            <div key={s.key} className="seg"
              style={{ width: `${(s.n / total) * 100}%`, background: m.color }}
              title={`${m.label}: ${s.n}`} />
          );
        })}
      </div>
      <div className="strat-legend">
        {strategy.map((s) => {
          const m = STRAT_META[s.key] || { color: "#5a6472", label: s.key };
          return (
            <span className="leg" key={s.key}>
              <span className="sw" style={{ background: m.color }} />
              {m.label} · {s.n}
            </span>
          );
        })}
      </div>
    </>
  );
}

function IcuBars({ icu }) {
  if (!icu?.length) return <div className="empty">no data yet</div>;
  const max = Math.max(...icu.map((d) => d.n));
  return (
    <div className="icu">
      {icu.map((d) => (
        <div className="icu-row" key={d.name}>
          <span className="icu-name">{d.name}</span>
          <div className="icu-track">
            <div className="icu-fill" style={{ width: `${(d.n / max) * 100}%` }} />
          </div>
          <span className="icu-n">{d.n}</span>
        </div>
      ))}
    </div>
  );
}
