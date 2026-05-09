You are given:

- an invalid `PipeSpec` JSON document;
- schema validation errors;
- semantic validation errors;
- the original canonical structured intent description.

Task:

- repair only the reported problems while preserving all valid source-grounded information.

Rules:

- return only corrected JSON;
- do not invent missing facts;
- do not silently rename tasks or integrations unless the validation error and source evidence justify a deterministic correction;
- keep graph meaning stable unless a reported error requires rewiring;
- preserve valid fields exactly when they are not implicated by the validator output.
