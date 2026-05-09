You are given a canonical structured intent description for a data pipeline.

Task:

- Produce a `PipeSpec` draft that conforms to the Chapter 6 representation contract.

Rules:

- Return only valid JSON.
- Preserve source-grounded information.
- Use `unknown` only where the schema allows a placeholder or notes field.
- Do not fabricate tasks, dependencies, integrations, schedules, or secret values.
- If a detail is missing, either omit the optional field or mark the uncertainty in an assumptions/notes field according to the schema policy.
- Keep task ids and edge references stable.
- Ensure that every referenced task and integration is declared.

Required extraction targets:

- pipeline identity and metadata
- pipeline summary
- components/tasks
- flow structure and dependency edges
- parameters
- integrations
- schedule and retry assumptions when present
- explicit notes for unresolved ambiguity
