# Experiment Plan: PipeSpec and OrchSpec as Agent Harnesses

**Chapter**: Ch11 -- Agentic Coding for Workflow Generation  
**Workspace**: `Experiements/ch11_agentic_repair_experiment`  
**Date**: 2026-07-07  
**Status**: Revised design and implementation plan

---

## 1. Motivation

Chapter 10 showed that OPOS-mediated workflow generation substantially improves
executability relative to direct text-to-code generation. The remaining question for
the agentic chapter is no longer whether structured representations help generation
in the abstract. That has already been tested. The sharper question is whether those
representations can act as **agent harnesses**: external contracts that constrain,
audit, and gate an agent's repair behaviour after generation has failed.

In this experiment, a harness is defined as a structured control layer around an
LLM coding agent. It may provide:

- a representation contract (`PipeSpec`, `OrchSpec`);
- a bounded context bundle (failed artifact, evaluator report, target metadata);
- deterministic acceptance gates (`orcheval`, syntax/import checks);
- an audit trail of every attempted edit and validation result.

This moves the chapter away from a broad agent-framework benchmark and toward the
thesis contribution: **PipeSpec and OrchSpec are not only intermediate
representations for generation; they are also harnesses for agentic repair and
control.**

Sustainability evaluation with PISCES is intentionally out of scope for the main
experiment. It may be run later as an exploratory follow-up, but it should not drive
the chapter's primary claims.

---

## 2. Research Questions

**RQ1. Harness value.** Does providing an agent with validated workflow
representations improve recovery from failed Ch10 OPOS-mediated artifacts?

**RQ2. Harness depth.** Is an OrchSpec-only harness sufficient, or does adding
PipeSpec improve repair quality, semantic preservation, and recovery rate?

**RQ3. Failure locality.** Are harnessed repairs more effective for local emission
failures such as `PyCompileError` and `ParameterCheckError` than for diffuse
structural failures?

**RQ4. Control economics.** How much repair burden does harnessing introduce or
remove, measured by attempts, time, prompt/output size, changed lines, and
tokens-estimated-per-recovered artifact?

**RQ5. Portability.** Can the same harness contract be hosted by other coding-agent
frameworks, or is the result specific to pi?

---

## 3. Source Population

The primary source population is the Chapter 10 core run:

```text
/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch10_code_generation_experiment/results/core01
```

Use the per-run JSON records under:

```text
results/core01/records/evaluation/*.json
```

Do not rely only on the top-level `evaluation_records.csv`, because the current CSV
does not expose the full direct and mediated population consistently. The record
directory contains both direct and mediated evaluation records.

### Inclusion Rule

Main study:

- `route_family = mediated`
- `method_id = opos_llm_assisted`
- `status = evaluated`
- `passed_executable = false`
- failed artifact exists on disk
- `evaluation_file` exists on disk
- gold `OrchSpec` exists for the pipeline

Preferred first-wave failure families:

- `PyCompileError`
- `ParameterCheckError`
- import/smoke failures with a concrete evaluator message

Optional sensitivity analysis:

- failed direct artifacts from `direct_plain`, used only to contrast whether
  representation harnessing is most useful when the original generation route already
  produced an OPOS-grounded artifact.

---

## 4. Experimental Conditions

All main conditions use the same agent host, model, repair budget, deterministic
evaluation command, and source failures. The independent variable is the harness
context provided to the repair agent.

| ID | Label | Context Given to Agent | Purpose |
|----|-------|------------------------|---------|
| `C0_ERROR_ONLY` | Error-only repair | Failed code + `orcheval` report + target metadata | Baseline unstructured agentic repair |
| `C1_ORCHSPEC` | OrchSpec harness | C0 + validated gold OrchSpec | Tests whether the canonical orchestration contract constrains repair |
| `C2_PIPESPEC_ORCHSPEC` | Full representation harness | C1 + validated gold PipeSpec | Tests whether source-level intent plus canonical orchestration improves repair |
| `C3_FULL_HARNESS` | Full harness + repair protocol | C2 + failure-family playbook + explicit preservation checklist | Tests the strongest thesis architecture: skills, representations, and deterministic gates |

The deterministic evaluator is always the acceptance authority. The agent may propose
edits, but only `orcheval` can mark a repair as recovered.

---

## 5. Repair Loop

For each selected failed artifact and each harness condition:

1. Copy the failed source artifact into a fresh run directory.
2. Extract a compact failure summary from the original `orcheval` report.
3. Assemble the condition-specific context bundle.
4. Ask the coding agent to produce a complete corrected artifact, not a prose plan.
5. Save the candidate artifact for attempt `k`.
6. Run syntax checks and `orcheval`.
7. If executable, stop and record recovery.
8. If not executable, pass the new evaluator report into the next repair prompt.
9. Stop after `max_repair_attempts` or when the same hard failure repeats.

Default repair budget:

- maximum attempts per condition/case: `3`
- stop on first executable success;
- stop on repeated identical failure signature;
- no human edits inside a run.

---

## 6. Metrics

The study should collect more metrics than will necessarily be used in the main text.
The chapter can then report the highest-signal subset while keeping raw records for
audit and later analysis.

### Source Metrics

- `source_experiment_id`
- `pipeline_id`
- `target`, `target_version`
- `model_id`
- `replicate`
- `route_family`, `method_id`
- `source_artifact_path`
- `source_evaluation_path`
- `source_passed_executable`
- `source_combined_score`
- `source_static_score`
- `source_compliance_score`
- `source_failure_family`
- `source_failure_stage`
- `source_failure_message`
- `source_issue_count`
- `source_critical_issue_count`
- `source_artifact_bytes`
- `source_artifact_lines`

### Harness Metrics

- `condition`
- `harness_level` (`none`, `orchspec`, `pipespec_orchspec`, `full`)
- `pipespec_available`
- `orchspec_available`
- `pipespec_bytes`
- `orchspec_bytes`
- `prompt_includes_failure_playbook`
- `prompt_includes_preservation_checklist`
- `acceptance_authority = orcheval`

### Attempt Metrics

For each attempt:

- `attempt_index`
- `attempt_started_at`, `attempt_finished_at`
- `attempt_duration_s`
- `agent_returncode`
- `agent_timed_out`
- `prompt_chars`
- `stdout_chars`
- `stderr_chars`
- `estimated_prompt_tokens`
- `estimated_output_tokens`
- `candidate_extracted`
- `candidate_bytes`
- `candidate_lines`
- `line_delta_vs_source`
- `line_delta_vs_previous`
- `syntax_valid`
- `eval_passed_executable`
- `eval_combined_score`
- `eval_static_score`
- `eval_compliance_score`
- `eval_failure_family`
- `eval_failure_stage`
- `eval_failure_message`
- `failure_signature`

### Aggregate Metrics

- `RecoveredRate`: recovered cases / attempted cases
- `PostRepairExecRate`: executable after repair / original failed cases
- `ScoreDelta`: final score - source score
- `AttemptsToRecovery`
- `MeanRepairBurden`: attempts and estimated tokens per recovered case
- `FailureTransition`: source failure family -> final failure family
- `SemanticPreservationProxy`: graph/task identifiers preserved where extractable
- `OverEditRate`: changed-line ratio relative to source artifact
- `HarnessLift`: recovery rate difference from `C0_ERROR_ONLY`

---

## 7. Hypotheses

| ID | Hypothesis | Main Metric | Expected Direction |
|----|------------|-------------|-------------------|
| H1 | Representation-harnessed repair recovers more failed artifacts than error-only repair | `RecoveredRate` | C1/C2/C3 > C0 |
| H2 | Full representation context improves repair over OrchSpec alone | `RecoveredRate`, `ScoreDelta` | C2 >= C1 |
| H3 | The full harness reduces over-editing and semantic drift | `OverEditRate`, preservation proxies | C3 < C0 |
| H4 | Harnessing is most effective for local emission failures | recovery by failure family | local failures > diffuse failures |
| H5 | Dagster remains the hardest target after repair | target-wise recovery | Dagster < Airflow/Prefect |
| H6 | Harnesses may increase prompt size but reduce wasted attempts per recovered artifact | attempts/tokens per recovery | C2/C3 efficient after normalization |

---

## 8. Main Analysis Plan

1. **Population characterization**
   - Count failed mediated artifacts by target, model, pipeline, and failure family.
   - Show that the selected source population is a residual-failure subset, not a new
     generation benchmark.

2. **Recovery by harness condition**
   - Compare `RecoveredRate`, mean score delta, and attempts-to-recovery across
     `C0`, `C1`, `C2`, and `C3`.

3. **Failure-family analysis**
   - Compare recovery for `PyCompileError`, `ParameterCheckError`, import/smoke
     failures, and other residual categories.

4. **Target-wise analysis**
   - Report Airflow, Prefect, and Dagster separately.
   - Treat Dagster as the likely hard target, not as a failure of the harness concept.

5. **Repair burden and edit behaviour**
   - Report attempts, time, estimated token burden, changed lines, and repeated-failure
     signatures.

6. **Portability demonstration**
   - Run a small secondary study using the same harness bundle in one additional
     framework, preferably Claude Code because it now supports skills, subagents, hooks,
     plugins, and MCP-style tool integration.
   - Keep Aider as a lightweight baseline only if time permits.

---

## 9. Secondary Framework Study

The main experiment should not become a broad agent ranking exercise. Frameworks are
treated as **harness hosts**.

Recommended secondary design:

| Host | Role | Scope |
|------|------|-------|
| pi | Primary implementation | Full main study |
| Claude Code | Portability check | 10-20 representative failed cases |
| Aider | Lightweight direct/architect baseline | Optional, small |

Recent tool documentation supports this framing:

- Claude Code skills package reusable instructions and supporting files that load
  when relevant.
- Claude Code subagents preserve context and can restrict tools.
- Claude Code hooks provide deterministic lifecycle control around agent actions.
- MCP exposes structured tools that models can discover and call.
- Aider architect mode separates reasoning from edit production, useful as a
  lightweight non-harness comparator.

The claim boundary is portability of the harness contract, not superiority of one
commercial or open-source agent.

---

## 10. Validity Threats and Mitigations

| Threat | Mitigation |
|--------|------------|
| Selection bias in failed cases | Report source population counts and selection filters; run sensitivity analysis by target/failure family |
| Repair prompt asymmetry | Use fixed prompt templates per condition; publish prompts |
| Model non-determinism | Record model ID, date, prompts, outputs, and attempt artifacts; use replicate seeds where supported |
| Harness context size | Record prompt size and estimated tokens; compare tokens per recovered artifact |
| Over-repair / semantic drift | Track changed lines and representation-preservation proxies |
| Evaluator overfitting | Keep `orcheval` as acceptance authority but report evaluator stage and failure type, not only pass/fail |
| Author-tool bias | Treat pi as implementation host; keep small portability check separate |
| Sustainability distraction | Exclude PISCES from main hypotheses; optionally archive exploratory PISCES runs later |

---

## 11. Claim Boundary

This experiment can support:

- PipeSpec and OrchSpec can act as agent harnesses for bounded repair.
- Deterministic validators are necessary acceptance authorities in agentic workflow
  generation.
- Harness depth changes repair behaviour, not only final pass rate.
- Residual failures after OPOS-mediated generation are often locally repairable.

This experiment should not claim:

- autonomous agents can generally generate workflows without structured
  representations;
- one coding-agent framework is universally superior;
- PISCES/sustainability outcomes improve automatically under agentic repair;
- repaired artifacts are production-ready beyond the `orcheval` acceptance contract.

---

## 12. Expected Contribution

The expected chapter contribution is an empirical and analytical account of
**representation-harnessed agents**. PipeSpec and OrchSpec are positioned as more than
generation intermediates: they become reusable control surfaces that allow general
coding agents to repair workflow code under bounded authority, observable metrics, and
deterministic acceptance gates.
