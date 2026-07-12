"""
RL helpers: state discretisation, action grid, reward, and a tiny
tile-coded SARSA-λ learner that runs in pure NumPy inside a single
Spark executor.
"""
from __future__ import annotations

import numpy as np

# ---- 24-feature state vector (spec'd in Task 6) --------------------------
STATE_FEATURES = [
    "sofa_total", "delta_sofa", "map", "heart_rate", "resp_rate",
    "spo2", "gcs", "platelets", "creatinine", "bilirubin",
    "pao2_fio2_ratio", "urine_output", "norepinephrine_dose",
    "dopamine_dose", "cumulative_fluid_ml", "age", "gender_enc",
    "hours_since_icu_admit", "hours_since_sepsis_onset",
    "cf_survival_bonus", "sofa_resp", "sofa_coag", "sofa_renal", "sofa_cv",
]

# ---- 5×5 action grid -----------------------------------------------------
VASO_LEVELS  = np.array([0.0, 0.05, 0.1, 0.2, 0.3])      # mcg/kg/min norepi eq.
FLUID_LEVELS = np.array([0,    250,  500, 1000, 2000])   # mL / h
N_ACTIONS    = len(VASO_LEVELS) * len(FLUID_LEVELS)       # 25

def action_id(vaso_idx: int, fluid_idx: int) -> int:
    return vaso_idx * len(FLUID_LEVELS) + fluid_idx

def action_unpack(a: int):
    return divmod(a, len(FLUID_LEVELS))     # → (vaso_idx, fluid_idx)


# ---- state → discrete bucket ---------------------------------------------
# Tile coding: bucket each of a small set of "driver" features, then hash.
# Keeping the state space small (a few thousand buckets) is critical for
# tabular Q-learning to converge in 500 episodes.
_DRIVER_FEATURES = ["sofa_total", "map", "gcs", "creatinine", "norepinephrine_dose"]
_DRIVER_BINS = {
    "sofa_total":           [0, 4, 8, 12, 16, 20, 24],
    "map":                  [0, 55, 65, 75, 90, 200],
    "gcs":                  [0, 6, 9, 13, 15],
    "creatinine":           [0, 1.2, 2.0, 3.5, 5.0, 20],
    "norepinephrine_dose":  [0, 0.01, 0.1, 0.3, 10],
}


def discretise_state(row) -> int:
    """Map a row-like object (dict, pandas Series) to a discrete bucket index."""
    idx = 0
    mult = 1
    for feat in _DRIVER_FEATURES:
        val = row.get(feat, 0.0) if hasattr(row, "get") else getattr(row, feat, 0.0)
        if val is None or val != val:  # NaN / missing
            val = 0.0
        bins = _DRIVER_BINS[feat]
        # np.digitize returns 1..len(bins); clamp into [0, len(bins)-1]
        b = max(0, min(len(bins) - 1, int(np.digitize(val, bins)) - 1))
        idx += b * mult
        mult *= len(bins)
    return idx


def n_states() -> int:
    n = 1
    for f in _DRIVER_FEATURES:
        n *= len(_DRIVER_BINS[f])
    return n


# ---- reward --------------------------------------------------------------
def compute_reward(delta_sofa_t, cf_bonus, fluid_ml, map_val, died_terminal=False):
    """
    Reward shaped per the spec:
      - penalise organ-failure increments strongly (-2 · ΔSOFA)
      - bonus for CF-recommended trajectory improvements (+1.5 · bonus)
      - penalty for fluid overload > 2L/h (-0.5)
      - modest bonus for MAP maintenance (+0.3)
      - terminal ±10 for survival
    """
    r  = -2.0 * (delta_sofa_t or 0.0)
    r +=  1.5 * (cf_bonus or 0.0)
    r -=  0.5 * (1.0 if (fluid_ml or 0) > 2000 else 0.0)
    r +=  0.3 * (1.0 if (map_val  or 0) >= 65   else 0.0)
    if died_terminal is not None:
        r += (-10.0 if died_terminal else 10.0)
    return r


# ---- tabular SARSA-λ -----------------------------------------------------
def sarsa_lambda_train(episodes, n_episodes=500,
                       alpha=0.01, gamma=0.99, lam=0.9,
                       epsilon=0.1, eps_decay=0.99, seed=0):
    """
    `episodes` is a list of lists of (state_idx, action_idx, reward) tuples.
    Returns a (n_states, N_ACTIONS) Q-table.

    Implementation note: we use **replacing traces** (not accumulating),
    which is the more numerically stable variant for tabular control.
    """
    rng = np.random.default_rng(seed)
    Q = np.zeros((n_states(), N_ACTIONS), dtype=np.float32)
    eps = epsilon

    # If we have fewer recorded episodes than n_episodes, we sample with
    # replacement — each training iteration is an "episode replay."
    for ep in range(n_episodes):
        if not episodes:
            break
        traj = episodes[rng.integers(len(episodes))]
        if len(traj) < 2:
            continue

        E = np.zeros_like(Q)        # eligibility trace
        s, a, r = traj[0]
        for t in range(1, len(traj)):
            s_next, a_next, r_next = traj[t]
            # ε-greedy wrt Q over the recorded next action
            if rng.random() < eps:
                a_next = int(rng.integers(N_ACTIONS))
            delta = r + gamma * Q[s_next, a_next] - Q[s, a]
            E[s, a] = 1.0                        # replacing trace
            Q += alpha * delta * E
            E *= gamma * lam
            s, a, r = s_next, a_next, r_next
        eps *= eps_decay
    return Q


def fedavg(q_list):
    """Federated averaging: element-wise mean of a list of Q-tables."""
    return np.mean(np.stack(q_list, axis=0), axis=0)
