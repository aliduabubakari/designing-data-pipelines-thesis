# Content Moderation Pipeline Evidence Bundle

## Thesis Name

Content Moderation Pipeline

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline.py`
- pipeline name: `content_moderation_pipeline`

## Why This Case Was Selected

- representative branch-merge case with a toxicity threshold decision and shared audit logging;
- useful for testing whether moderation semantics remain distinguishable from generic branching;
- adds a platform-safety domain case to the annotation queue.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_branch_merge_05_content_moderation_pipeline.py.pipelinespec.json`

## Evidence Summary

- The pipeline scans user content, checks toxicity, routes toxic content to removal and flagging or safe content to publication, then writes an audit log.
- The evidence references a threshold of `0.7` as part of the moderation note.
- The pipeline is daily from `2024-01-01`.

## Known Ambiguities To Preserve

- The exact moderation model and threshold implementation are not formalized in the evidence.
- The platform target for published content is not named.
- User-flagging side effects are described conceptually rather than through explicit integrations.
