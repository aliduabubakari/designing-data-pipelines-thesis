# Climate Data Fusion Pipeline Evidence Bundle

## Thesis Name

Climate Data Fusion Pipeline

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py`
- pipeline name: `climate_data_fusion_pipeline`

## Why This Case Was Selected

- representative controlled graph-structure running case;
- ideal for measuring edge preservation, branch preservation, join preservation, and portability;
- directly supports the structural representation argument in Chapters 4 to 6.

## Source Evidence Used

1. Chapter 4 running-case description in `/Users/abubakarialidu/Desktop/Plan for thesis/Ch04_Corpus_Running_Cases_and_Experimental_Design.tex`
2. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py/C0_FULL_STRUCTURED.txt`
3. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py/specs/C0.json`
4. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_fan_out_fan_in_01_climate_data_fusion.py.pipelinespec.json`

## Evidence Summary

- The pipeline is a controlled fan-out/fan-in workflow with five download branches and five corresponding normalization branches.
- The branch outputs converge into a single merge step that produces a unified climate dataset.
- The external systems include one FTP source and four HTTP API sources.
- The available structured evidence indicates a daily cron schedule with a `2024-01-01` start date and retries on each task.

## Known Ambiguities To Preserve

- The timezone is not explicit in the available evidence.
- No executor-specific resource settings are present in the evidence and should not be invented.
