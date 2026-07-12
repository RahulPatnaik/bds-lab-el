/* DistCF-SOFA showcase — data + interactions.
   All figures come from the last synthetic-mini pipeline run
   (evaluation_report.csv + parquet aggregates). */

const DATA = {
  strategy: [
    { key: "early_vasopressor", label: "Early vasopressor", n: 144, color: "#4cc9f0" },
    { key: "fluid_restrict_5L", label: "Fluid restrict 5L", n: 128, color: "#7ee787" },
    { key: "standard_care",     label: "Standard care",     n: 104, color: "#5a6472" },
    { key: "fluid_liberal",     label: "Fluid liberal",     n:  68, color: "#f0b429" },
    { key: "fluid_restrict_3L", label: "Fluid restrict 3L", n:  56, color: "#a78bfa" },
  ],
  icu: [
    { name: "MICU",  n: 180 },
    { name: "SICU",  n:  98 },
    { name: "CVICU", n:  97 },
    { name: "TSICU", n:  84 },
    { name: "NSICU", n:  41 },
  ],
};

/* ---- easing count-up ---- */
function animateCount(el) {
  const target = parseFloat(el.dataset.count);
  const dec = parseInt(el.dataset.dec || "0", 10);
  const suffix = el.dataset.suffix || "";
  const dur = 1100;
  const start = performance.now();
  const from = 0;
  function frame(now) {
    const t = Math.min((now - start) / dur, 1);
    const eased = 1 - Math.pow(1 - t, 3); // easeOutCubic
    const val = from + (target - from) * eased;
    el.textContent = formatNum(val, dec) + suffix;
    if (t < 1) requestAnimationFrame(frame);
    else el.textContent = formatNum(target, dec) + suffix;
  }
  requestAnimationFrame(frame);
}

function formatNum(v, dec) {
  if (dec === 0) return Math.round(v).toLocaleString("en-US");
  return v.toFixed(dec);
}

/* ---- reveal on scroll ---- */
const seen = new WeakSet();
const io = new IntersectionObserver((entries) => {
  entries.forEach((e) => {
    if (!e.isIntersecting || seen.has(e.target)) return;
    seen.add(e.target);
    activate(e.target);
  });
}, { threshold: 0.35 });

function activate(scope) {
  scope.querySelectorAll("[data-count]").forEach(animateCount);
  scope.querySelectorAll(".bar-fill").forEach((b) => b.classList.add("shown"));
  const g = scope.querySelector(".gauge");
  if (g) {
    const pct = g.style.getPropertyValue("--pct");
    g.style.setProperty("--pct", "0");
    requestAnimationFrame(() => requestAnimationFrame(() => g.style.setProperty("--pct", pct)));
  }
  scope.querySelectorAll(".seg[data-w]").forEach((s) => (s.style.width = s.dataset.w));
  scope.querySelectorAll(".icu-fill[data-w]").forEach((f) => (f.style.width = f.dataset.w));
}

/* ---- build strategy stacked bar ---- */
function buildStrategy() {
  const total = DATA.strategy.reduce((a, s) => a + s.n, 0);
  const wrap = document.getElementById("strat");
  const legend = document.createElement("div");
  legend.className = "strat-legend";
  DATA.strategy.forEach((s) => {
    const seg = document.createElement("div");
    seg.className = "seg";
    seg.style.background = s.color;
    seg.dataset.w = ((s.n / total) * 100).toFixed(2) + "%";
    seg.title = `${s.label}: ${s.n} stays`;
    wrap.appendChild(seg);

    const leg = document.createElement("span");
    leg.className = "leg";
    const sw = document.createElement("span");
    sw.className = "sw";
    sw.style.background = s.color;
    leg.append(sw, `${s.label} · ${s.n}`);
    legend.appendChild(leg);
  });
  wrap.after(legend);
}

/* ---- build ICU bars ---- */
function buildICU() {
  const max = Math.max(...DATA.icu.map((d) => d.n));
  const wrap = document.getElementById("icu");
  DATA.icu.forEach((d) => {
    const row = document.createElement("div");
    row.className = "icu-row";

    const name = document.createElement("span");
    name.className = "icu-name";
    name.textContent = d.name;

    const track = document.createElement("div");
    track.className = "icu-track";
    const fill = document.createElement("div");
    fill.className = "icu-fill";
    fill.dataset.w = ((d.n / max) * 100).toFixed(1) + "%";
    track.appendChild(fill);

    const n = document.createElement("span");
    n.className = "icu-n";
    n.textContent = d.n;

    row.append(name, track, n);
    wrap.appendChild(row);
  });
}

/* ---- ecg path length for the sweep dash ---- */
function primeECG() {
  const p = document.getElementById("ecg-path");
  if (!p) return;
  const len = Math.ceil(p.getTotalLength());
  p.style.setProperty("--len", len);
}

document.addEventListener("DOMContentLoaded", () => {
  buildStrategy();
  buildICU();
  primeECG();
  document.querySelectorAll(".hero, .card, .metrics").forEach((el) => io.observe(el));
  // hero is likely already in view on load — kick it immediately
  const hero = document.querySelector(".hero");
  if (hero) { seen.add(hero); activate(hero); }
});
