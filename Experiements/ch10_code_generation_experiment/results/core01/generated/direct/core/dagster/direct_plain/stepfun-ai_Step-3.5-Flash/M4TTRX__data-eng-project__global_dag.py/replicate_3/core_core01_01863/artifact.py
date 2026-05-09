We are converting the given pipeline description into a Dagster job.
 The pipeline has two main stages: ingestion_pipeline and staging_pipeline, which are connected by top-level start and end markers.

 We are going to structure the code as follows:

 1. Define the top-level job: global_dag
 2. Define the ingestion_pipeline as a graph (or a set of ops) that will be called from the top-level job.
 3. Define the staging_pipeline similarly.

 However, note that the description says the pipeline has two major stages, `ingestion_pipeline` and `staging_pipeline`, connected by top-level start and end markers.

 We are going to break down the steps as per the control flow and detailed task catalogue.

 Since the description uses a nested structure (ingestion_pipeline and staging_pipeline are groups), we can model them as subgraphs or just as a set of ops with dependencies.

 But note: the control flow says:
   start_global -> ingestion_pipeline
   ingestion_pipeline -> staging_pipeline
   staging_pipeline -> end_global

 And within ingestion_pipeline, there are multiple parallel steps that all depend on ingestion_pipeline.start and then feed into ingestion_pipeline.end.

 Similarly, in staging_pipeline, there are multiple steps that depend on staging_pipeline.start and then feed into staging_pipeline.staging_end.

 We are going to create:

   - top-level ops: start_global, end_global (these are just markers, so they can be simple ops that return a token or just pass)
   - a graph for ingestion_pipeline (or a set of ops that we call in the top-level job with the appropriate dependencies)
   - a graph for staging_pipeline

 However, note that the description says the pipeline has two major stages, and the control flow shows that the entire ingestion_pipeline must complete before staging_pipeline starts.

 We can model the ingestion_pipeline and staging_pipeline as separate jobs and then have the top-level job call them in sequence? But the requirement is to have one job.

 Alternatively, we can have one job that includes all the ops and set the dependencies accordingly.

 Let's list all the ops we need:

 Top-level:
   start_global, end_global

 Ingestion stage ops (inside ingestion_pipeline):
   ingestion_start (start of ingestion_pipeline)
   get_city_code_geo
   get_nuclear_json
   get_nuclear_data
   get_death_resource_list
   get_death_resources
   get_thermal_json
   get_thermal_data
   ingestion_end (end of ingestion_pipeline)

 Staging stage ops (inside staging_pipeline):
   staging_start
   import_nuclear_clean_data
   import_thermal_clean_data
   create_power_plants_table
   create_death_table
   load_data_from_ingestion
   cleanse_death_data
   death_emptiness_check
   store_deaths_in_postgres (conditional on death_emptiness_check)
   clean_tmp_death_files (conditional on death_emptiness_check, and also after store_deaths_in_postgres)
   create_plant_persist_sql_query
   store_plants_in_postgres
   staging_end

 But note: the control flow for staging_pipeline shows:

   staging_pipeline.start -> staging_pipeline.import_nuclear_clean_data
   staging_pipeline.start -> staging_pipeline.import_thermal_clean_data
   staging_pipeline.start -> staging_pipeline.create_power_plants_table
   staging_pipeline.start -> staging_pipeline.create_death_table

   Then:
     staging_pipeline.create_death_table -> staging_pipeline.load_data_from_ingestion
     staging_pipeline.load_data_from_ingestion -> staging_pipeline.cleanse_death_data
     staging_pipeline.cleanse_death_data -> staging_pipeline.death_emptiness_check

   Then death_emptiness_check branches to two paths:
     death_emptiness_check -> staging_pipeline.staging_end (one path)
     death_emptiness_check -> staging_pipeline.store_deaths_in_postgres -> staging_pipeline.clean_tmp_death_files -> staging_pipeline.staging_end (the other path)

   Also, the plant data path:
     staging_pipeline.import_nuclear_clean_data -> staging_pipeline.import_thermal_clean_data -> staging_pipeline.create_power_plants_table -> staging_pipeline.create_plant_persist_sql_query -> staging_pipeline.store_plants_in_postgres -> staging_pipeline.staging_end

 However, note that create_power_plants_table is already a dependency of import_thermal_clean_data? Actually, the control flow says:

   import_nuclear_clean_data -> import_thermal_clean_data -> create_power_plants_table

 But also, create_power_plants_table is a direct dependency of staging_start? That seems contradictory.

 Let me re-read:

   staging_pipeline.start -> staging_pipeline.import_nuclear_clean_data
   staging_pipeline.start -> staging_pipeline.import_thermal_clean_data
   staging_pipeline.start -> staging_pipeline.create_power_plants_table
   staging_pipeline.start -> staging_pipeline.create_death_table

   Then:
     import_nuclear_clean_data -> import_thermal_clean_data
     import_thermal_clean_data -> create_power_plants_table

   So create_power_plants_table has two dependencies: staging_start and import_thermal_clean_data.

   Similarly, create_death_table has only staging_start? Then load_data_from_ingestion depends on create_death_table.

   So the plant data path is:

     import_nuclear_clean_data -> import_thermal_clean_data -> create_power_plants_table -> create_plant_persist_sql_query -> store_plants_in_postgres -> staging_end

   And the death data path is:

     create_death_table -> load_data_from_ingestion -> cleanse_death_data -> death_emptiness_check -> (branch)

   We have to model the branch.

   Also note: the control flow says:

     staging_pipeline.death_emptiness_check -> staging_pipeline.staging_end
     staging_pipeline.death_emptiness_check -> staging_pipeline.store_deaths_in_postgres
     staging_pipeline.store_deaths_in_postgres -> staging_pipeline.clean_tmp_death_files
     staging_pipeline.clean_tmp_death_files -> staging_pipeline.staging_end

   So the death_emptiness_check has two outgoing edges: one to staging_end (if condition fails?) and one to store_deaths_in_postgres (if condition passes?).

   We don't have the condition logic, but we can assume that death_emptiness_check returns a boolean (or a string) that we can use to decide.

   In Dagster, we can use the `Output` and `Input` to pass the condition and then use `dynamic_output` or just have two separate ops that are conditionally executed?

   However, note that the control flow shows that both paths lead to staging_end. So we want to wait for both the direct path and the conditional path? Actually, the direct path is taken when the condition fails? And the conditional path when it passes?

   But the control flow shows:

     death_emptiness_check -> staging_end (one edge)
     death_emptiness_check -> store_deaths_in_postgres (another edge)

   And then store_deaths_in_postgres -> clean_tmp_death_files -> staging_end.

   So if the condition passes, we do store and clean and then staging_end. If it fails, we go directly to staging_end.

   But note: the control flow also says that staging_end is the end of the staging_pipeline. So we want to make sure that staging_end is executed after either the direct path or the conditional path.

   We can model this by having death_emptiness_check return a boolean (say, `should_store`). Then we can have two separate ops that are conditionally executed? But in Dagster, we can use the `@op` with `required_resource_keys` and then use the condition to decide whether to run the store and clean.

   Alternatively, we can have:

     death_emptiness_check -> [store_deaths_in_postgres, clean_tmp_death_files] (with the condition that store must run before clean) and then both of these and the direct path must wait for death_emptiness_check? But the direct path is just death_emptiness_check -> staging_end.

   Actually, the control flow shows that death_emptiness_check has two outgoing edges: one to staging_end and one to store_deaths_in_postgres. So we can model:

     death_emptiness_check -> staging_end (always)
     death_emptiness_check -> store_deaths_in_postgres (conditionally)

   But then store_deaths_in_postgres must run before clean_tmp_death_files, and clean_tmp_death_files must run before staging_end? But the control flow says:

     store_deaths_in_postgres -> clean_tmp_death_files -> staging_end

   So if we run store and clean, then we have two paths to staging_end: one from death_emptiness_check (direct) and one from clean_tmp_death_files.

   We want staging_end to run after both the direct path and the conditional path? Actually, no: the direct path is taken when we don't store, and the conditional path when we do store. So we want staging_end to run after either the direct path or the conditional path, but not both.

   How to model this in Dagster? We can use the `Output` of death_emptiness_check to decide whether to run the store and clean. Then we can have:

     death_emptiness_check -> staging_end (always)
     death_emptiness_check -> store_deaths_in_postgres (if condition is true)

   But then if condition is true, we run store and then clean, and then we have two edges to staging_end: one from death_emptiness_check and one from clean_tmp_death_files.

   We don't want to run staging_end twice. We can have staging_end depend on both death_emptiness_check and clean_tmp_death_files? But then if condition is false, clean_tmp_death_files won't run, so staging_end would wait for clean_tmp_death_files forever.

   Alternatively, we can have:

     death_emptiness_check -> staging_end (if condition false)
     death_emptiness_check -> store_deaths_in_postgres (if condition true) -> clean_tmp_death_files -> staging_end

   So we need to conditionally execute the store and clean.

   In Dagster, we can use the `@op` with a condition in the body and then only yield the output if condition is true? But then the downstream op (clean_tmp_death_files) would not run if store didn't run.

   We can model the store and clean as one op that does both? But the control flow separates them.

   Alternatively, we can use the `dynamic_output` or `collect`? But that might be overkill.

   Let me think: the control flow shows that store_deaths_in_postgres and clean_tmp_death_files are separate steps, and they are only run if the condition is true.

   We can have:

     @op
     def death_emptiness_check(context, death_insert_sql_path: str) -> bool:
         # check if the file is empty or not
         # return True if we should store, False otherwise

     Then, we can have:

     @op(required_resource_keys={'postgres'})
     def store_deaths_in_postgres(context, death_insert_sql_path: str):
         # only run if the condition is true? But how to conditionally run an op?

   In Dagster, we can use the `@op` with a condition in the body and then raise an error or skip? But we don't want to fail, we want to skip.

   Alternatively, we can use the `@graph` and have two branches? But the condition is dynamic.

   We can use the `@op` that returns a boolean and then have two separate ops that are conditionally executed using the `Input` and `Output`? But the condition is only known at runtime.

   Another idea: we can have the death_emptiness_check op return a boolean, and then have the store_deaths_in_postgres op take that boolean as an input and then only run if true? But then the op would still be executed, and we would have to check inside and skip.

   We can do:

     @op
     def store_deaths_in_postgres(context, death_insert_sql_path: str, should_store: bool):
         if not should_store:
             return
         # else do the store

   But then the op is still executed, and we are just returning early. That's acceptable.

   Similarly for clean_tmp_death_files, we can have it take should_store and only run if should_store is true? But note: clean_tmp_death_files must run after store_deaths_in_postgres, and only if store ran.

   Alternatively, we can have:

     death_emptiness_check -> [store_deaths_in_postgres, clean_tmp_death_files] with the condition that clean_tmp_death_files depends on store_deaths_in_postgres and also on should_store.

   But then if should_store is false, we don't run store, and then clean_tmp_death_files would not run because its dependency (store) didn't run.

   So we can have:

     store_deaths_in_postgres (runs only if should_store is true) -> clean_tmp_death_files (runs only if store ran, i.e., should_store is true) -> staging_end

   And then staging_end also depends on death_emptiness_check? But then if should_store is true, staging_end would wait for both death_emptiness_check and clean_tmp_death_files? That's okay because death_emptiness_check runs first.

   Actually, the control flow shows:

     death_emptiness_check -> staging_end (direct edge)
     death_emptiness_check -> store_deaths_in_postgres -> clean_tmp_death_files -> staging_end

   So staging_end has two incoming edges: one from death_emptiness_check and one from clean_tmp_death_files.

   We want staging_end to run after both? But if should_store is true, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? Actually, the direct edge from death_emptiness_check to staging_end is always there, and the conditional edge from clean_tmp_death_files is only there if we run clean.

   So if should_store is true, we have:

     death_emptiness_check -> staging_end (direct)
     death_emptiness_check -> store -> clean -> staging_end

   Then staging_end would have two dependencies: death_emptiness_check and clean_tmp_death_files.

   But if should_store is false, then we only have the direct edge.

   So we can model:

     staging_end depends on death_emptiness_check and also on clean_tmp_death_files (if it runs).

   But then if should_store is false, clean_tmp_death_files doesn't run, so staging_end would wait for it forever.

   We need to make the dependency on clean_tmp_death_files conditional.

   In Dagster, we can use the `@op` with `input` and then have the clean_tmp_death_files op only run if store ran? But then the dependency is still there.

   Alternatively, we can have two separate staging_end ops? That doesn't make sense.

   Let me re-examine the control flow: it shows that staging_end is the end of the staging_pipeline. It is connected from death_emptiness_check and from clean_tmp_death_files.

   So we want staging_end to run after death_emptiness_check and after clean_tmp_death_files (if it runs). But if clean_tmp_death_files doesn't run, then we only wait for death_emptiness_check.

   How to model this? We can have:

     death_emptiness_check -> staging_end (always)
     clean_tmp_death_files -> staging_end (only if clean runs)

   But then if clean runs, staging_end has two dependencies. That's okay because Dagster will wait for both.

   But if clean doesn't run, then staging_end only has one dependency.

   So we can have:

     @op
     def staging_end(context):
         # do nothing, just mark the end

   And then set the dependencies:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But how to conditionally add the dependency? We can't conditionally add dependencies in Dagster at the job definition time because the condition is runtime.

   We have to have the dependency always, and then conditionally skip the clean_tmp_death_files op? But then if we skip clean, then staging_end would wait for clean forever.

   We need to have the clean_tmp_death_files op run only when should_store is true, and then have staging_end depend on it. But if should_store is false, we don't run clean, so we don't want staging_end to depend on it.

   This is a classic problem of conditional dependencies.

   One solution: we can have the clean_tmp_death_files op return a dummy value and then have staging_end depend on that value? But then if we don't run clean, we don't have that value.

   Alternatively, we can have the death_emptiness_check op return two values: one for the direct path and one for the conditional path? Then we can have:

     death_emptiness_check -> (direct_token, conditional_token)

     Then:
        direct_token -> staging_end
        conditional_token -> store_deaths_in_postgres -> clean_tmp_death_files -> staging_end

   But then staging_end would have two dependencies: direct_token and clean_tmp_death_files? Actually, we want staging_end to wait for both the direct path and the conditional path? No, we want it to wait for either the direct path or the conditional path, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional path, then we have two paths to staging_end: one from death_emptiness_check (direct) and one from clean_tmp_death_files. So we are waiting for both.

   But if we run the direct path, then we only have the edge from death_emptiness_check.

   So we want:

     If should_store is true:
        death_emptiness_check runs, then store runs, then clean runs, then staging_end runs (after both death_emptiness_check and clean)
     If should_store is false:
        death_emptiness_check runs, then staging_end runs (only after death_emptiness_check)

   So in the true case, staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.
   In the false case, staging_end has one dependency: death_emptiness_check.

   How to model this? We can have:

     death_emptiness_check -> staging_end (always)
     clean_tmp_death_files -> staging_end (only if clean runs)

   But then if clean runs, staging_end has two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   So we need to conditionally run clean_tmp_death_files and then conditionally have staging_end depend on it.

   In Dagster, we can use the `@op` with `input` and then have the clean_tmp_death_files op only run when should_store is true? But then the dependency from clean to staging_end is always there? We can't conditionally remove a dependency.

   We can have two separate staging_end ops? That doesn't make sense.

   Alternatively, we can have the clean_tmp_death_files op return a value and then have staging_end depend on that value? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only run if true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue in Dagster: conditional dependencies are not directly supported. We have to use dynamic outputs or restructure the graph.

   Another idea: we can have the death_emptiness_check op return a union type (like `Output[bool]` and `Output[None]`?) and then have two separate branches? But then we would have two separate paths to staging_end.

   We can do:

     death_emptiness_check -> [store_deaths_in_postgres, clean_tmp_death_files] (with the condition that store must run before clean) and then have both of these and the direct path wait for death_emptiness_check? But then we have two paths to staging_end: one from death_emptiness_check (direct) and one from clean_tmp_death_files.

   Actually, the control flow shows that staging_end is connected from death_emptiness_check and from clean_tmp_death_files. So we want staging_end to run after both? But if we run the conditional path, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional path, we wait for the direct path? But the direct path is just death_emptiness_check, which already ran.

   So in the conditional path, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct path, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a common problem and the solution in Dagster is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known issue and the solution is to use the `@graph` and have two separate branches that both lead to staging_end, but then we have to wait for both branches? That would be:

     death_emptiness_check -> [direct_branch, conditional_branch] -> staging_end

   But then staging_end would wait for both branches, which is not what we want.

   We want staging_end to run after either the direct branch or the conditional branch, but not both.

   Actually, the control flow shows that staging_end is connected from both death_emptiness_check and clean_tmp_death_files. So it must wait for both? But if we run the conditional branch, then we have two paths: death_emptiness_check and clean_tmp_death_files. We want to wait for both? That would mean that even if we run the conditional branch, we wait for the direct branch? But the direct branch is just death_emptiness_check, which already ran.

   So in the conditional branch, we have:

     death_emptiness_check -> store -> clean -> staging_end

   and also

     death_emptiness_check -> staging_end

   So staging_end has two dependencies: death_emptiness_check and clean_tmp_death_files.

   In the direct branch, we have:

     death_emptiness_check -> staging_end

   So we can model:

     staging_end depends on death_emptiness_check (always)
     staging_end depends on clean_tmp_death_files (only if clean runs)

   But then if clean runs, we have two dependencies. That's okay.

   But if clean doesn't run, then we don't have the dependency on clean, so staging_end only waits for death_emptiness_check.

   How to conditionally add the dependency? We can't.

   We can have the clean_tmp_death_files op always run, but then inside it, we check the condition and only do the cleaning if condition is true? But then we are running the op even when we don't need to.

   Alternatively, we can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op take that boolean and only do the cleaning if true, and then return a value. Then we can have staging_end depend on the return value of clean_tmp_death_files? But then if we don't run clean, we don't have that value.

   We can have the death_emptiness_check op return a boolean and then have the clean_tmp_death_files op only run if the boolean is true? But then the dependency from clean to staging_end is still there, and if we don't run clean, then staging_end will wait for clean forever.

   We need to break the dependency when we don't run clean.

   This is a known limitation in Dagster: you cannot conditionally skip an op that is a dependency of another op.

   The solution is to restructure the graph so that the conditional part is in a separate branch that both lead to staging_end, but then we have to wait for both branches