# Corpus-Scale Run Scaffold

This experiment is ready to scale beyond the three pilot cases once more canonical intents are prepared.

## Current Policy

- `pilot_complete` means the case has a canonical intent, accepted gold PipeSpec, accepted gold OPOS, and at least one validated pilot run.
- A pipeline is `ready_for_extraction` when its canonical intent file exists.
- A pipeline is `ready_for_scoring` when its canonical intent, gold PipeSpec, and gold OPOS all exist.

## Readiness Audit

Run:

```bash
cd "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment"
source ".venv/bin/activate"
python scripts/10_prepare_corpus_queue.py
```

This writes:

- `manifests/corpus_readiness.csv`
- `manifests/corpus_run_queue.csv`

By default, the queue excludes the three pilot-complete pipelines so the file acts as a backlog for the remaining corpus. To include the pilots in the queue, use:

```bash
python scripts/10_prepare_corpus_queue.py --include-pilots
```

## Scaling Rule

Do not run the full 40-pipeline extraction loop until the readiness report shows all intended cases as `ready_for_extraction=yes`. For corpus-level representation-quality scoring, also require `ready_for_scoring=yes`.

## Recommended Order

1. Complete source bundles and canonical intents for the remaining pipelines.
2. Re-run the readiness audit and confirm the queue.
3. Execute extraction, validation/repair, OPOS compile, and portability stages over the queued pipelines.
4. Add corpus-level aggregation only after gold annotations exist for the intended scoring subset.

## Queue Runner

When the queue is populated, run:

```bash
cd "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment"
source ".venv/bin/activate"
python scripts/11_run_corpus_queue.py --include-portability
```

The queue runner now loads local defaults from [`.env`](/Users/abubakarialidu/Desktop/Plan%20for%20thesis/Experiements/ch06_representation_experiment/.env), including `DEEPINFRA_TOKEN`, the default model id, the default run id, and a shared extraction budget of `20000` max tokens.

To preview the commands without executing them:

```bash
python scripts/11_run_corpus_queue.py --include-portability --dry-run
```

## General Preservation Scoring

Once a queued batch finishes, score all scoring-ready cases with one command:

```bash
cd "/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment"
source ".venv/bin/activate"
python scripts/12_score_preservation.py --model-id gpt_oss_120b --run-id corpus01 --scope ready --output-prefix corpus01_preservation
```

Useful scope options:

- `--scope pilot` scores only the three pilot-complete cases.
- `--scope accepted` scores only accepted-gold corpus extensions.
- `--scope ready` scores both pilots and accepted-gold cases together.
