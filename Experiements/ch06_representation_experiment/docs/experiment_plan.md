# Experiment Plan

## Goal

Build a Chapter 6 experiment that evaluates whether the new representation layer is expressive, faithful, validatable, and portable.

## Source of Truth Policy

The experiment does not use the legacy corpus JSON as gold truth.

Instead:

- the legacy corpus remains a source-discovery aid only;
- the new canonical intent descriptions become the evaluation inputs;
- the new re-annotated `PipeSpec` files become the gold reference for representation quality;
- the accepted gold `PipeSpec` files become the source for gold `OPOS`.

## Runtime Toolchain Policy

The experiment should use the actual local toolchain implementations:

- `/Users/abubakarialidu/pipespec` for PipeSpec generation, validation, correction, and diff;
- `/Users/abubakarialidu/opos` for strict PipeSpec-to-OPOS compilation, OPOS validation, semantic diff, and adapter-based projection checks.

The experiment folder is therefore an orchestration and evaluation workspace, not a replacement schema implementation.

## Experimental Units

Each pipeline case has:

- one source evidence bundle;
- one canonical structured intent description;
- one reviewed gold `PipeSpec`;
- one reviewed gold `OPOS`.

The main run unit is:

- `(pipeline_id, model, run_id)`

## Main Experiment Families

### 1. Schema Coverage

Question:

- Does `PipeSpec` capture the concepts needed by the selected corpus?

Measurements:

- required field coverage;
- optional field coverage;
- concept-family coverage for tasks, edges, inputs, outputs, parameters, schedule, retries, integrations, secrets, and environment/infrastructure details;
- unsupported-concept count.

### 2. Representation Quality

Question:

- Does the extracted representation preserve the intended pipeline meaning?

Measurements:

- task precision, recall, and F1;
- edge precision, recall, and F1;
- I/O coverage;
- parameter coverage;
- integration coverage;
- schedule preservation;
- domain-operation preservation for pipelines that contain specialized operations.

### 3. Semantic Validation

Question:

- Can the representation layer catch invalid graphs and inconsistent references before code generation?

Measurements:

- schema pass rate;
- semantic pass rate;
- detection rate for controlled mutations;
- localization quality of reported errors;
- actionability of validator messages.

### 4. Portability

Question:

- Can `OPOS` preserve pipeline meaning across target orchestrators?

Measurements:

- projection success by target;
- preserved tasks and edges after target projection;
- preserved schedule semantics;
- preserved integrations;
- unsupported-feature warnings;
- repeated compilation stability.

## Input Format Decision

For Chapter 6, the recommended input should be the new canonical structured intent description, not the raw `C9` prose. This keeps the experiment aligned with Chapter 5, which argues that the most stable upstream input is a compact structured description with explicit topology and operational facts.

`C9` can still be retained as auxiliary source evidence when drafting canonical intents, but it should not define the final evaluation input format.

## Sample Sizes

Current recommended setup:

- `40` pipelines in the full corpus;
- `3` DeepInfra models;
- `1` canonical intent per pipeline;
- `n=3` repeated runs per pipeline-model pair if you want a robustness estimate, otherwise `n=1` for the first pass.

That gives:

- first-pass benchmark: `40 x 3 = 120` extraction runs;
- robustness benchmark: `40 x 3 x 3 = 360` extraction runs.

## Immediate Build Order

1. Create the new manifest and file layout.
2. Populate source evidence bundles.
3. Write canonical structured intents.
4. Re-annotate gold `PipeSpec` from scratch.
5. Validate and review the gold set.
6. Compile gold `OPOS`.
7. Run extraction across the chosen models.
8. Score schema coverage and representation quality.
9. Run semantic mutation testing.
10. Run portability projections.
