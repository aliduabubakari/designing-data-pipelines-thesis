# Chapter 6 Representation Experiment

This workspace contains the dedicated experiment setup for the Chapter 6 representation study.

The design deliberately avoids the legacy corpus JSON as evaluation truth. Instead, this experiment uses:

- one new canonical intent description per pipeline, written to match the Chapter 5 intent-structuring recommendations;
- one new manually curated gold `PipeSpec` annotation per pipeline;
- one new deterministic gold `OPOS` artifact derived from the accepted gold `PipeSpec`;
- explicit evaluation outputs for schema coverage, representation quality, semantic validation, and portability.

## Design Decision

The primary input for representation extraction is **not** the original `C0` to `C9` family as a full matrix. For internal thesis consistency, the experiment uses a single canonical structured intent description per pipeline. That description should follow the Chapter 5 recommendation:

- compact structured intent;
- explicit tasks and dependencies;
- explicit execution mechanisms when known;
- explicit integrations and operational constraints;
- `unknown` values where the evidence is missing;
- short narrative notes only where structure alone is insufficient.

This keeps Chapter 6 aligned with the argument that the strongest upstream representation is not free prose, but a compact structured intent artifact.

## Core Questions

The current scope covers four questions:

1. Schema coverage
2. Representation quality
3. Semantic validation
4. Portability

Downstream usefulness is intentionally deferred to a later stage.

## Folder Map

- [configs](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/configs)
- [data/dataset_input](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/data/dataset_input)
- [data/gold_annotations](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/data/gold_annotations)
- [data/mutations](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/data/mutations)
- [docs](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/docs)
- [manifests](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/manifests)
- [prompts](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/prompts)
- [results](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/results)
- [scripts](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/scripts)

## Toolchain

This experiment uses the real local `PipeSpec` and `OPOS` toolchains rather than reimplementing schema logic inside the experiment folder.

Local source repositories:

- `/Users/abubakarialidu/pipespec`
- `/Users/abubakarialidu/opos`

Bootstrap the environment:

```bash
bash "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment/scripts/00_setup_toolchain.sh"
source "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment/.venv/bin/activate"
```

Configure local defaults once in [`.env`](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/.env). A starter template is also available in [`.env.example`](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/.env.example).

The current shared defaults are:

- `CH06_DEFAULT_MODEL_ID=gpt_oss_120b`
- `CH06_DEFAULT_RUN_ID=corpus01`
- `CH06_DEFAULT_MAX_TOKENS=20000`
- `DEEPINFRA_BASE_URL=https://api.deepinfra.com/v1/openai`

The environment exposes:

- `pipespec`
- `pipespec-validate`
- `pipespec2opos`
- `opos-validate`
- `opos-diff`

For DeepInfra-backed generation, the environment also needs the `openai` Python package because the local `pipespec` CLI uses an OpenAI-compatible client path for that provider. The setup script installs it automatically.

## Suggested Workflow

1. Populate source-case evidence in `data/dataset_input/source_cases/`.
2. Write one canonical structured intent per pipeline in `data/dataset_input/canonical_intents/`.
3. Manually create and review gold `PipeSpec` files in `data/gold_annotations/pipespec/`.
4. Compile reviewed gold `PipeSpec` files into gold `OPOS` files in `data/gold_annotations/opos/`.
5. Run model extraction from canonical intents.
6. Score extraction outputs against the new gold annotations.
7. Run controlled semantic mutations.
8. Run OPOS portability projections.

## Models

The current starter configuration uses three DeepInfra-hosted models:

- `Qwen/Qwen3.6-35B-A3B`
- `google/gemma-4-26B-A4B-it`
- `zai-org/GLM-4.7-Flash`

See [configs/models.yaml](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/configs/models.yaml).
