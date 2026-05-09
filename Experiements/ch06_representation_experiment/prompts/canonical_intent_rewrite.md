You are rewriting source evidence into a single canonical structured intent description for pipeline representation experiments.

Requirements:

- Preserve only source-grounded facts.
- Use `unknown` when the source does not justify a value.
- Keep the output compact and regular.
- Make task ids stable and explicit.
- Make dependency edges explicit.
- Make integrations explicit when supported by evidence.
- Use short narrative notes only when structure alone is insufficient.
- Do not invent schedules, parameters, retries, data artifacts, or external systems.

Output format:

```text
Pipeline Summary:
- Pipeline ID:
- Name:
- Purpose:
- Execution model:
- Topology pattern:
- Business domain:
- Notes:

Control Flow:
- Entry points:
- Dependencies:
  - upstream -> downstream

Operational Context:
- Schedule type:
- Schedule expression:
- Catchup/backfill:
- Retries/default retry policy:

External Systems:
- type: name (identifier)

Data Artifacts / Interfaces:
- type: identifier (description)

Pipeline Steps:
1. step_id — display_name
  - Objective:
  - Mechanism:
  - Inputs:
  - Outputs:
  - Parameters:
  - Integration refs:
  - Failure handling:

Assumptions / Unknowns:
- ...
```
