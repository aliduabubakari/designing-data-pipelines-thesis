# etl_import_ensembl Evidence Bundle

## Thesis Name

etl_import_ensembl

## Pipeline Identifier

- corpus pipeline id: `Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py`
- pipeline name: `etl_import_ensembl`

## Why This Case Was Selected

- part of the final corpus-completion wave needed to reach full 40-pipeline coverage;
- included to ensure the representation and OPOS stages cover real-world orchestrator patterns, not only synthetic cases;
- retained so the downstream code-generation stage has a complete OPOS set.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py.pipelinespec.json`

## Evidence Summary

- Pipeline ID: Ferlab-Ste-Justine__clin-pipelines-dags__etl_import_ensembl.py
- Name: etl_import_ensembl
- Purpose: ETL pipeline for importing Ensembl genomic data from FTP to object storage and processing with Spark
- Execution model: batch
- Topology pattern: linear
- Business domain: genomics
- Notes: Downloads Ensembl mapping files from FTP, checks for new versions, uploads to object storage, then processes with Spark
- Dependencies (directed edges):

## Known Ambiguities To Preserve

- any schedule or retry settings not explicitly visible in the structured source should remain `unknown` rather than guessed;
- connector authentication details and secret names should remain abstract unless the source names them directly;
- implementation placeholders, training-template gaps, and commented-out branches should be preserved as observed limitations rather than repaired in the gold intent.
