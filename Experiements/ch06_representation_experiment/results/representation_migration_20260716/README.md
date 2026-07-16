# Frozen representation migration archive

Archive: `representation_migration_20260716`

This directory contains a deterministic current OrchSpec compilation for each of the 40 accepted
PipeSpec artifacts, one evidence report per case, a summary, and a manifest with implementation
commits and SHA-256 hashes. The preserved historical OPOS directory was read only and was not
overwritten.

Frozen implementation commits:

- PipeSpec: `cdb5debd469d202c3e6be443c8ef0a142cbe535c`
- OrchSpec: `a6846a8884f9088f0853f63f67367a11b0de41a2`

Rebuild from the workspace root with the frozen repositories checked out and clean:

```bash
PYTHONPATH=/Users/abubakarialidu/orchspec/src:/Users/abubakarialidu/pipespec/src \
  python3 /Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment/scripts/16_build_current_representation_migration.py \
  --pipespec-repo /Users/abubakarialidu/pipespec \
  --orchspec-repo /Users/abubakarialidu/orchspec \
  --expected-pipespec-commit cdb5debd469d202c3e6be443c8ef0a142cbe535c \
  --expected-orchspec-commit a6846a8884f9088f0853f63f67367a11b0de41a2 \
  --archive-dir /Users/abubakarialidu/Desktop/Plan for thesis/Experiements/ch06_representation_experiment/results/representation_migration_20260716 \
  --verify-existing
```

See `manifest.json` for case-level hashes and `summary.json` for aggregate results.
