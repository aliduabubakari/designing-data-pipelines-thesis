# Government Data Integration Pipeline Evidence Bundle

## Thesis Name

Government Data Integration Pipeline

## Pipeline Identifier

- corpus pipeline id: `M4TTRX__data-eng-project__global_dag.py`
- pipeline name: `global_dag`

## Why This Case Was Selected

- representative high-realism original corpus case;
- stresses mixed mechanisms, nested stages, conditional behavior, and database integration;
- directly supports the Chapter 4 and Chapter 5 running-case narrative.

## Source Evidence Used

1. Chapter 4 running-case description in `/Users/abubakarialidu/Desktop/Plan for thesis/Ch04_Corpus_Running_Cases_and_Experimental_Design.tex`
2. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/M4TTRX__data-eng-project__global_dag.py/C0_FULL_STRUCTURED.txt`
3. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/M4TTRX__data-eng-project__global_dag.py/specs/C0.json`
4. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/M4TTRX__data-eng-project__global_dag.py.pipelinespec.json`

## Evidence Summary

- The pipeline processes French government data about death records and power plants.
- It is organized into two main stages: `ingestion_pipeline` and `staging_pipeline`.
- Ingestion downloads city geolocation data, nuclear metadata, thermal metadata, and death-resource metadata, then materializes raw data files.
- Staging cleans plant data, creates database tables, loads death data, generates SQL insertion files, conditionally branches on death-data emptiness, loads PostgreSQL tables, and cleans temporary artifacts.
- The case combines shell commands, Python callables, SQL tasks, files, generated SQL, Redis keys, PostgreSQL tables, and HTTP APIs.
- The extracted structured evidence indicates a manual trigger with no recurring schedule expression.

## Known Ambiguities To Preserve

- The exact orchestration construct used for `ingestion_pipeline` and `staging_pipeline` should be preserved carefully during annotation. They may correspond to nested groups or sub-DAG-like structures rather than ordinary tasks.
- Start and end marker nodes have unknown execution mechanism and should not be overinterpreted as business-logic tasks.
- Branch semantics for `death_emptiness_check` should be annotated explicitly without inventing unsupported trigger rules.
