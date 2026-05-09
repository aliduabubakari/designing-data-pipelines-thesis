# Multi-Channel Marketing Campaign Evidence Bundle

## Thesis Name

Multi-Channel Marketing Campaign

## Pipeline Identifier

- corpus pipeline id: `synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py`
- pipeline name: `multi_channel_marketing_campaign`

## Why This Case Was Selected

- representative fan-out-only case with one shared segment input and three parallel notification channels;
- useful for testing parallel downstream preservation without an explicit fan-in;
- adds mixed communication integrations to the ready-for-annotation queue.

## Source Evidence Used

1. Structured variant description:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py/C0_FULL_STRUCTURED.txt`
2. Structured JSON variant for provenance and field recovery:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_variants/synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py/specs/C0.json`
3. Legacy extracted corpus JSON used only as a discovery aid, not as gold truth:
   `/Users/abubakarialidu/Desktop/Plan for thesis/Experiements/dataset_corpus/pipeline_specs/synthetic-generator-v2__synthetic_fan_out_only_00_multi_channel_marketing_campaign.py.pipelinespec.json`

## Evidence Summary

- The pipeline loads a customer-segment CSV and fans it out to email, SMS, and push-notification campaign tasks.
- Each downstream branch operates in parallel on the same customer-segment data.
- The evidence specifies a daily schedule beginning on `2024-01-01` and a two-retry default pattern.

## Known Ambiguities To Preserve

- The campaign-content payloads are not described.
- The SMS and push services are named only generically as HTTP APIs.
- Timezone, credentials, and rate-limiting behavior are not specified.
