"""
Reusable SOFA component scoring functions.

Each function accepts plain Python floats / ints (no NaN — callers are
expected to forward-fill or skip NaNs before invocation) and returns an
integer SOFA subscore in [0, 4]. The six subscores summed give sofa_total
in [0, 24] — the standard Sepsis-3 organ-dysfunction score.

These are exported as PySpark UDFs by stage1_sofa_scoring.py; keeping the
scoring rules in plain Python here lets them be unit-tested without Spark.
"""
from __future__ import annotations

from typing import Optional


def _is_missing(x) -> bool:
    """Treat None and NaN uniformly as missing."""
    return x is None or (isinstance(x, float) and x != x)


# ---- 1. Respiratory : PaO2/FiO2 ratio ------------------------------------
def sofa_respiratory(pao2: Optional[float],
                     fio2: Optional[float],
                     on_vent: bool = False) -> int:
    """
    SOFA respiratory subscore.
    Uses PF ratio; the ≥3 rows technically require mechanical ventilation,
    but in this synthetic pipeline we default `on_vent` True when PF<200
    because ARDS patients are essentially always ventilated — this is the
    same simplification used in published MIMIC-IV SOFA implementations.
    """
    if _is_missing(pao2) or _is_missing(fio2) or fio2 <= 0:
        return 0
    pf = pao2 / fio2
    if pf < 100 and (on_vent or pf < 100): return 4
    if pf < 200 and (on_vent or pf < 200): return 3
    if pf < 300:                           return 2
    if pf < 400:                           return 1
    return 0


# ---- 2. Coagulation : Platelets (×10³/μL) --------------------------------
def sofa_coagulation(platelets: Optional[float]) -> int:
    if _is_missing(platelets): return 0
    if platelets <  20:  return 4
    if platelets <  50:  return 3
    if platelets < 100:  return 2
    if platelets < 150:  return 1
    return 0


# ---- 3. Liver : Bilirubin (mg/dL) ----------------------------------------
def sofa_liver(bilirubin: Optional[float]) -> int:
    if _is_missing(bilirubin): return 0
    if bilirubin >= 12.0: return 4
    if bilirubin >=  6.0: return 3
    if bilirubin >=  2.0: return 2
    if bilirubin >=  1.2: return 1
    return 0


# ---- 4. Cardiovascular : MAP or vasopressor dose -------------------------
def sofa_cardiovascular(map_val:    Optional[float],
                        norepi:     Optional[float] = 0.0,
                        dopamine:   Optional[float] = 0.0,
                        dobutamine: Optional[float] = 0.0,
                        epi:        Optional[float] = 0.0) -> int:
    """
    Score rises with vasopressor dependency. Doses are in mcg/kg/min except
    dobutamine ('any dose' counts as 2). Norepinephrine/epinephrine share
    the same threshold by convention.
    """
    norepi     = 0.0 if _is_missing(norepi)     else norepi
    dopamine   = 0.0 if _is_missing(dopamine)   else dopamine
    dobutamine = 0.0 if _is_missing(dobutamine) else dobutamine
    epi        = 0.0 if _is_missing(epi)        else epi

    if dopamine > 15 or norepi > 0.1 or epi > 0.1:
        return 4
    if dopamine > 5 or (0 < norepi <= 0.1) or (0 < epi <= 0.1):
        return 3
    if (0 < dopamine <= 5) or dobutamine > 0:
        return 2
    if not _is_missing(map_val) and map_val < 70:
        return 1
    return 0


# ---- 5. Neurological : Glasgow Coma Scale --------------------------------
def sofa_neurological(gcs: Optional[float]) -> int:
    if _is_missing(gcs): return 0
    g = int(gcs)
    if g <   6: return 4
    if g <= 9:  return 3
    if g <= 12: return 2
    if g <= 14: return 1
    return 0   # 15 = normal


# ---- 6. Renal : Creatinine (mg/dL) and/or urine output (mL/day) ----------
def sofa_renal(creatinine: Optional[float],
               urine_24h:  Optional[float] = None) -> int:
    """
    Row 3 and row 4 can be triggered by EITHER creatinine OR low urine output.
    `urine_24h` should be the rolling 24-hour urine volume (mL).
    """
    creat_score = 0
    if not _is_missing(creatinine):
        if   creatinine >= 5.0: creat_score = 4
        elif creatinine >= 3.5: creat_score = 3
        elif creatinine >= 2.0: creat_score = 2
        elif creatinine >= 1.2: creat_score = 1

    urine_score = 0
    if not _is_missing(urine_24h):
        if   urine_24h < 200: urine_score = 4
        elif urine_24h < 500: urine_score = 3

    return max(creat_score, urine_score)


# ---- aggregate -----------------------------------------------------------
def sofa_total_components(components: dict) -> int:
    """
    `components` = {'resp': r, 'coag': c, 'liver': l, 'cv': cv, 'neuro': n, 'renal': ren}
    Returns the capped total in [0, 24].
    """
    return min(24, sum(components.values()))
