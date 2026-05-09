# Chapter 9 Experiment Workspace

This folder is the working home for the Chapter 9 experiment line on
knowledge-grounded and agentic workflow generation.

The chapter-level question is:

> How should in-context knowledge be supplied to LLM systems so they can
> generate executable workflow code more reliably, and at what cost?

## Role in the thesis

This experiment workspace supports:

- Chapter 9 architecture and matched-comparison reporting
- the planned calibrated repeat-versus-escalate experiment
- collection of tables, figures, and notes used directly in the thesis draft

## Current source inputs

The current evidence base for Chapter 9 draws on these source files:

- `/Users/abubakarialidu/spec-matters/multi_agent_icws/docs/architecture.md`
- `/Users/abubakarialidu/spec-matters/multi_agent_icws/docs/comparison_architecture_and_experimental_plan.txt`
- `/Users/abubakarialidu/spec-matters/multi_agent_icws/README.md`
- `/Users/abubakarialidu/spec-matters/multi_agent_icws/paper_results/c9_control_strategy/RESULTS_OVERVIEW.md`
- `/Users/abubakarialidu/spec-matters/multi_agent_icws/paper_results/c9_control_strategy/all_runs_consolidated.csv`

The planned escalation experiment should also use the model-scaling evidence
from the Qwen study as a calibration source.

## Current completed results to cite

The current matched C9 comparison already supports these chapter-level claims:

- Direct prompting: `76.0%`
- Taxonomy-guided single-shot: `78.9%`
- Conditional residual guidance (CRG): `93.8%`
- Conditional residual guidance plus targeted retrieval (CRG+TR): `94.1%`

Important interpretation notes:

- taxonomy guidance helps, but modestly
- adaptive control is the main completed gain
- targeted retrieval adds a small increment on top of strong adaptive control
- Dagster remains the most informative hard target in the current matched set

## Planned Chapter 9 experiment

The next major experiment for this folder is the calibrated escalation study.

### Research focus

Test whether a cost-aware multi-agent policy can:

- repeat when failure appears stochastic or localized,
- repair when the workflow meaning appears stable but a local defect is exposed,
- escalate only when evidence suggests model-capability failure.

### Planned policy actions

- `accept`
- `repeat_same_model`
- `repair_same_model`
- `escalate_next_model`
- `defer_to_human_or_oracle`

### Planned baselines

- direct one-shot small model
- direct one-shot large model
- repeat-only small model
- fixed cascade
- calibrated cascade
- multi-agent without escalation
- multi-agent with calibrated escalation

### Planned metrics

- executable rate
- overall pass rate
- attempt-0 pass rate
- semantic fidelity score
- cost per executable workflow
- latency per executable workflow
- attempts per success
- escalation rate
- repair success rate

## Suggested folder growth

As the experiment matures, this folder can hold:

- `notes/` for design notes and interpretation logs
- `plans/` for frozen policy definitions and benchmark manifests
- `tables/` for thesis-ready CSV summaries
- `figures/` for rendered plots and diagrams
- `results/` for experiment outputs copied or linked from active run folders

## Immediate drafting use

This folder should support three Chapter 9 writing tasks first:

- document the architecture and current comparison evidence
- formalize the calibrated escalation experiment design
- collect the exact tables and figure data needed for the chapter draft
