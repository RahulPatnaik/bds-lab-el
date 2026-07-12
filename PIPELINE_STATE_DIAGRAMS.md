# DistCF-SOFA — Pipeline State Diagrams

Two views of the same 6-stage pipeline:

1. **Novel/visual** — styled like a living organism passing through metabolic states, for
   intuition-building and presentations.
2. **Peer draft** — plain UML state-diagram notation, suitable as a paper/report figure.

Open this file in VS Code with the "Markdown Preview Mermaid Support" extension (or any
Mermaid-aware previewer) to render both diagrams inline.

---

## 1. Novel / visual version

```mermaid
stateDiagram-v2
    classDef raw       fill:#2b2d42,color:#edf2f4,stroke:#8d99ae,stroke-width:2px
    classDef compute   fill:#5e548e,color:#f5f3f7,stroke:#9f86c0,stroke-width:2px
    classDef causal    fill:#1b4332,color:#d8f3dc,stroke:#52b788,stroke-width:2px
    classDef learn     fill:#7f1d1d,color:#fee2e2,stroke:#ef4444,stroke-width:2px
    classDef verdict   fill:#7c2d12,color:#ffedd5,stroke:#fb923c,stroke-width:2px
    classDef artifact  fill:#0c4a6e,color:#e0f2fe,stroke:#38bdf8,stroke-width:1px,stroke-dasharray: 4 3

    [*] --> Dormant

    Dormant: 🌑 Dormant\n(no cohort yet)
    Dormant --> Extracting : trigger pipeline run

    state "🧬 Extracting (Stage 0)" as Extracting {
        [*] --> ProbingPostgres
        ProbingPostgres --> SyntheticGenesis : MIMIC-IV unreachable
        ProbingPostgres --> RealExtraction : MIMIC-IV reachable (unused path)
        SyntheticGenesis --> CohortBorn
        RealExtraction --> CohortBorn
        CohortBorn --> [*]
    }
    class Extracting raw

    Extracting --> Scoring : raw CSVs land in\nHDFS:/sepsis/raw/*

    state "🩺 Scoring (Stage 1) — organs speak" as Scoring {
        [*] --> JoiningVitalsTreatments
        JoiningVitalsTreatments --> ForwardFilling : sparse labs ffilled 8h
        ForwardFilling --> SixOrgansVote : resp·coag·liver·cv·neuro·renal
        SixOrgansVote --> SepsisFlagged : ΔSOFA ≥ 2 from baseline
        SepsisFlagged --> [*]
    }
    class Scoring compute

    Scoring --> Confounding : sofa_total Parquet\n(partitioned by icu_type)

    state "⚖️ Confounding (Stage 2) — untangling cause" as Confounding {
        [*] --> LaggingFeatures
        LaggingFeatures --> FittingThreeLRs : vaso · fluid_hi · antibiotic_early
        FittingThreeLRs --> ClippingPropensities : clip to [0.01, 0.99]
        ClippingPropensities --> WeightsBorn : IPTW = 1/p or 1/(1-p)
        WeightsBorn --> [*]
    }
    class Confounding causal

    Confounding --> Dreaming : propensity Parquet

    state "💭 Dreaming (Stage 3) — counterfactual multiverse" as Dreaming {
        [*] --> FittingDynamics
        FittingDynamics --> BranchingTimelines : 5 strategies ×\n50 MC rollouts × 72h
        BranchingTimelines --> fluid_restrict_3L
        BranchingTimelines --> fluid_restrict_5L
        BranchingTimelines --> fluid_liberal
        BranchingTimelines --> early_vasopressor
        BranchingTimelines --> standard_care
        fluid_restrict_3L --> CollapsingToBest
        fluid_restrict_5L --> CollapsingToBest
        fluid_liberal --> CollapsingToBest
        early_vasopressor --> CollapsingToBest
        standard_care --> CollapsingToBest
        CollapsingToBest --> [*] : argmin ΔSOFA →\ncf_survival_bonus
    }
    class Dreaming causal

    Dreaming --> Federating : cf_outcomes Parquet

    state "🧠 Federating (Stage 4) — five minds, one policy" as Federating {
        [*] --> SplitByICU
        SplitByICU --> MICU_learns
        SplitByICU --> SICU_learns
        SplitByICU --> CVICU_learns
        SplitByICU --> TSICU_learns
        SplitByICU --> NSICU_learns
        MICU_learns --> Averaging : SARSA(λ), replacing traces
        SICU_learns --> Averaging
        CVICU_learns --> Averaging
        TSICU_learns --> Averaging
        NSICU_learns --> Averaging
        Averaging --> GlobalPolicyBorn : FedAvg(Q₁..Q₅)
        GlobalPolicyBorn --> [*]
    }
    class Federating learn

    Federating --> Judging : global_Q.pkl\n(6,300 states × 25 actions)

    state "⚔️ Judging (Stage 5) — policy vs. clinician" as Judging {
        [*] --> ComputingPiStar
        ComputingPiStar --> ComparingToObserved : argmax Q(s,·)
        ComparingToObserved --> MeasuringAgreement : action_agreement_rate
        MeasuringAgreement --> ReducingVariance : CF-IS vs standard IS
        ReducingVariance --> EstimatingMortality : IPTW-reweighted
        EstimatingMortality --> [*]
    }
    class Judging verdict

    Judging --> Verdict

    Verdict: 📜 Verdict\nevaluation_report.csv\n(11 metrics)
    class Verdict artifact

    Verdict --> [*]

    note right of Dreaming
        Each strategy is a parallel
        timeline simulated forward;
        only the BEST one survives
        to inform the reward signal.
    end note

    note right of Federating
        No patient data crosses
        an ICU boundary — only the
        trained Q-table does.
        This *is* the "federated" part.
    end note
```

---

## 2. Peer-draft version (plain UML state diagram)

```mermaid
stateDiagram-v2
    [*] --> Idle

    Idle --> Extraction : run_pipeline.sh

    state Extraction {
        [*] --> CheckPostgres
        CheckPostgres --> SyntheticCohort : DB unreachable
        CheckPostgres --> RealCohort : DB reachable
        SyntheticCohort --> [*]
        RealCohort --> [*]
    }

    Extraction --> SOFAScoring : raw/*.csv written to HDFS

    state SOFAScoring {
        [*] --> JoinVitalsTreatments
        JoinVitalsTreatments --> ForwardFillLabs
        ForwardFillLabs --> ComputeSubscores
        ComputeSubscores --> FlagSepsisOnset
        FlagSepsisOnset --> [*]
    }

    SOFAScoring --> PropensityEstimation : sofa/ Parquet written

    state PropensityEstimation {
        [*] --> LagFeatures
        LagFeatures --> FitLogisticModels
        FitLogisticModels --> ClipAndInvertWeights
        ClipAndInvertWeights --> [*]
    }

    PropensityEstimation --> CounterfactualSimulation : propensity/ Parquet written

    state CounterfactualSimulation {
        [*] --> FitTransitionModel
        FitTransitionModel --> SimulateStrategies
        SimulateStrategies --> SelectBestStrategy
        SelectBestStrategy --> [*]
    }

    CounterfactualSimulation --> PolicyTraining : cf_outcomes/ Parquet written

    state PolicyTraining {
        [*] --> PartitionByICUType
        PartitionByICUType --> TrainSARSALambda
        TrainSARSALambda --> FederatedAverage
        FederatedAverage --> [*]
    }

    PolicyTraining --> PolicyEvaluation : global_Q.pkl written

    state PolicyEvaluation {
        [*] --> ComputeGreedyPolicy
        ComputeGreedyPolicy --> ComputeAgreementRate
        ComputeAgreementRate --> ComputeVarianceReduction
        ComputeVarianceReduction --> ComputeMortalityEstimate
        ComputeMortalityEstimate --> [*]
    }

    PolicyEvaluation --> Complete : evaluation_report.csv written

    Complete --> [*]
```

---

## 3. Presenter script (for diagram 1 — "Novel / visual version")

~290 words, speakable in about 2 minutes at a normal pace. Read aloud while pointing at the
corresponding state on screen.

> We start **dormant** — no cohort, no scores, no policy yet.
>
> First, **extraction**: the pipeline tries to pull real MIMIC-IV data from Postgres. It's
> unavailable here, so it falls back to a synthetic cohort with the identical schema. Either
> way, raw patient data lands on **HDFS** — the only handoff point between every stage in
> this pipeline, which is what lets each stage run as its own independent Spark job.
>
> Next, **SOFA scoring**. Six organ systems — respiratory, coagulation, liver,
> cardiovascular, neurological, renal — each vote a score from zero to four off forward-filled
> vitals and labs. Summed together, and if a patient's score jumps by two or more from
> baseline, we flag sepsis onset — the standard Sepsis-3 definition.
>
> Then **confounding**. Sicker patients get more treatment, so raw correlation lies to you.
> We fit propensity models — for vasopressors, fluids, antibiotics — using only what the
> clinician knew *before* they acted, then convert those into inverse-propensity weights.
> Standard causal-inference machinery, run at cohort scale.
>
> Now the unusual part: **dreaming**. For every patient we simulate five alternate treatment
> strategies seventy-two hours forward, fifty Monte Carlo rollouts each, and keep only the
> best outcome. The gap between what actually happened and that best alternative becomes a
> counterfactual signal we carry forward.
>
> Then **federating**. We split patients by ICU type and train a separate reinforcement
> learning agent — SARSA-lambda — independently per ICU. Raw patient data never leaves its
> partition; only the trained Q-table does, and we average those five tables into one global
> policy. That's federated learning in the literal sense.
>
> Finally, **judging**: we compare what our learned policy would have done against what
> clinicians actually did, hour by hour. That agreement rate drives a variance-reduced policy
> value estimate and a reweighted mortality estimate.
>
> Everything collapses into one **verdict** — a single CSV, eleven metrics — answering one
> question: is the learned policy actually better, and how confident can we be?
