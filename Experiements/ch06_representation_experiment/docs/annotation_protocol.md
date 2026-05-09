# Annotation Protocol

## Purpose

This protocol defines how to create the new Chapter 6 gold corpus from scratch.

## Annotation Layers

Each pipeline should be represented at four layers:

1. source evidence bundle;
2. canonical structured intent description;
3. gold `PipeSpec`;
4. gold `OPOS`.

## Annotation Principles

- Do not copy the legacy corpus JSON into the new gold set.
- Use source evidence directly wherever possible.
- Preserve uncertainty explicitly with `unknown` rather than guessing.
- Keep task identities stable across intent, `PipeSpec`, and `OPOS`.
- Make graph structure explicit.
- Keep integrations grounded in observed evidence.
- Never expose real secret values.

## Canonical Intent Rules

The canonical intent description should follow the Chapter 5 recommendation:

- compact structured format;
- explicit task list;
- explicit dependency edges;
- explicit inputs and outputs when observable;
- explicit parameters when observable;
- explicit integrations when observable;
- explicit schedule and retries when observable;
- explicit unknowns when not observable;
- minimal narrative support.

## Gold PipeSpec Rules

The gold `PipeSpec` must be manually reviewed and accepted before it is treated as reference truth.

Review checklist:

- all task ids are stable and unique;
- all dependency edges reference valid tasks;
- graph entry points are consistent;
- declared integrations are referenced correctly;
- schedule fields are internally consistent;
- parameters and secrets are separated appropriately;
- optional fields are omitted only when truly unsupported or unknown.

## Gold OPOS Rules

Gold `OPOS` should be produced by deterministic compilation from the accepted gold `PipeSpec`, then reviewed for:

- task preservation;
- edge preservation;
- stable ordering;
- preserved schedule meaning;
- preserved integration links;
- expected warnings for unsupported abstractions.

## File Naming

Use one file per pipeline:

- `data/dataset_input/source_cases/<pipeline_id>/`
- `data/dataset_input/canonical_intents/<pipeline_id>.md`
- `data/gold_annotations/pipespec/<pipeline_id>.json`
- `data/gold_annotations/opos/<pipeline_id>.json`

## Review Status Values

Use these statuses in the manifest:

- `pending_source_bundle`
- `pending_canonical_intent`
- `pending_gold_pipespec`
- `in_review`
- `accepted_gold`
- `pilot_complete`
- `blocked`
