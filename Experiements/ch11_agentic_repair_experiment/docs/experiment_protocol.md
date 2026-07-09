# Chapter 11 Harnessed Repair Protocol

## Purpose

Test whether PipeSpec and OrchSpec can act as harnesses for coding agents repairing
failed workflow artifacts from the Chapter 10 OPOS-mediated experiment.

This is a residual-failure experiment. It does not replace the Chapter 10
direct-versus-mediated generation study. Instead, it asks whether the representations
created for that lifecycle can also control and improve bounded agentic repair.

## Source Population

Primary source:

- `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch10_code_generation_experiment/results/core01`

Primary record source:

- `records/evaluation/*.json`

Main selection rule:

- `route_family = mediated`
- `method_id = opos_llm_assisted`
- `status = evaluated`
- `passed_executable = false`
- source artifact exists
- source evaluation report exists
- gold OrchSpec exists

Gold representation roots:

- PipeSpec: `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment/data/gold_annotations/pipespec`
- OrchSpec: `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment/data/gold_annotations/opos`

## Harness Conditions

`C0_ERROR_ONLY`

- failed code
- original evaluator report
- target metadata
- no representation context

`C1_ORCHSPEC`

- C0 bundle
- validated gold OrchSpec

`C2_PIPESPEC_ORCHSPEC`

- C1 bundle
- validated gold PipeSpec

`C3_FULL_HARNESS`

- C2 bundle
- failure-family playbook
- explicit representation-preservation checklist
- explicit statement that `orcheval` is the only acceptance authority

## Repair Budget

- maximum 3 attempts per condition/case
- stop immediately on executable success
- stop on repeated identical hard-failure signature
- no manual edits inside a run

## Acceptance Authority

Only `orcheval` can mark a candidate as recovered.

The agent may:

- propose repaired code;
- explain its repair internally through the prompt response;
- use the representation harness as context.

The agent may not:

- override evaluator failure;
- ignore the target orchestrator;
- rewrite the workflow into a materially different pipeline;
- continue beyond the attempt budget.

## Triage Labels

Each source failure is assigned one of:

- `repairable_local`: concrete syntax/import/parameter failure;
- `repairable_target_contract`: target API or orchestrator contract mismatch;
- `diffuse_structural`: evaluator failure without a narrow local repair signal;
- `missing_context`: artifact or representation context unavailable;
- `escalate`: not suitable for bounded repair.

The first study wave should focus on `repairable_local` and
`repairable_target_contract`.

## Metrics

Record metrics at three levels.

Source level:

- source target/model/pipeline/replicate;
- source scores;
- source failure family, stage, message, issue counts;
- artifact size and line count.

Harness level:

- condition;
- PipeSpec/OrchSpec availability and size;
- prompt features included;
- acceptance authority.

Attempt level:

- duration;
- prompt/output size and estimated tokens;
- syntax validity;
- `orcheval` pass/fail and scores;
- failure transition;
- line deltas versus source and previous attempt;
- repeated failure signatures.

## Main Outcomes

`RecoveredRate`

- recovered executable cases / attempted repair cases.

`HarnessLift`

- recovery rate under harnessed conditions minus recovery rate under `C0_ERROR_ONLY`.

`PostRepairExecRate`

- executable cases after repair / original failed mediated cases in the selected
  population.

`RepairBurden`

- attempts, wall-clock time, and estimated tokens per recovered case.

`FailureTransition`

- source failure family to final failure family.

`OverEditRate`

- changed-line ratio relative to the failed source artifact.

## Minimal First Run

Recommended smoke run:

- 2 Airflow `PyCompileError` cases;
- 2 Prefect `PyCompileError` cases;
- 2 Dagster `ParameterCheckError` or compile/import cases;
- conditions: `C0_ERROR_ONLY`, `C1_ORCHSPEC`, `C2_PIPESPEC_ORCHSPEC`;
- one model.

Recommended first analytical run:

- all mediated failures in `PyCompileError` and `ParameterCheckError` families;
- all three targets;
- conditions C0-C3;
- one primary repair model.

## Optional Exploratory Work

PISCES may be run later on recovered artifacts, but it is not part of the main
hypotheses.

A small cross-framework demonstration may run the same harness bundle in Claude Code
or Aider, but framework comparison remains secondary.

## Claim Boundary

This protocol supports claims about bounded, evaluator-grounded, representation-
harnessed repair. It does not support universal claims about autonomous agents,
production readiness, or sustainability improvement.
