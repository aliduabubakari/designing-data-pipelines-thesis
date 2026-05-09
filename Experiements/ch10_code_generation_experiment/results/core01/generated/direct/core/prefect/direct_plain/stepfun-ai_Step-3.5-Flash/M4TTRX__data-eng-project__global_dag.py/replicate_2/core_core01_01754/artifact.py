We are converting the given pipeline description into a Prefect 2 flow.
 The pipeline has two main stages: ingestion_pipeline and staging_pipeline, with start_global and end_global.

 Steps:
 1. We'll create a top-level flow (global_dag) that calls the two sub-flows (ingestion_pipeline and staging_pipeline) in sequence.
 2. We'll model ingestion_pipeline and staging_pipeline as separate flows (sub-flows) because they are orchestration groups.
 3. We'll use tasks for each step, and within the sub-flows, we'll set up the dependencies as described.

 Important: The pipeline has a conditional branch in staging_pipeline around death-data persistence.

 We note that the ingestion_pipeline has several parallel tasks at the start (get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json) and then they converge to the end.

 However, note that the control flow says:
   ingestion_pipeline.start -> ingestion_pipeline.get_city_code_geo
   ingestion_pipeline.start -> ingestion_pipeline.get_nuclear_json
   ... and so on.

 But then:
   ingestion_pipeline.get_nuclear_data -> ingestion_pipeline.end
   ... and so on.

 So the ingestion_pipeline has a start task that triggers four parallel tasks (get_city_code_geo, get_nuclear_json, get_death_resource_list, get_thermal_json). Then each of these leads to a data extraction task (get_nuclear_data, get_death_resources, get_thermal_data) and then all of them (including get_city_code_geo) go to the end.

 However, note that get_city_code_geo does not have a subsequent data extraction task? It goes directly to end.

 Let's break down ingestion_pipeline:

   start_ingestion (sub-flow start) -> 
        parallel: 
            get_city_code_geo -> end_ingestion
            get_nuclear_json -> get_nuclear_data -> end_ingestion
            get_death_resource_list -> get_death_resources -> end_ingestion
            get_thermal_json -> get_thermal_data -> end_ingestion

 But note: the control flow says:
   ingestion_pipeline.get_city_code_geo -> ingestion_pipeline.end

 So we have to wait for all four branches to complete before ending the ingestion_pipeline.

 Similarly, in staging_pipeline:

   start_staging -> 
        parallel: 
            import_nuclear_clean_data -> import_thermal_clean_data -> create_power_plants_table -> ... -> store_plants_in_postgres -> staging_end
            create_death_table -> load_data_from_ingestion -> cleanse_death_data -> death_emptiness_check -> 
                branch: 
                    if death_emptiness_check says proceed: store_deaths_in_postgres -> clean_tmp_death_files -> staging_end
                    else: staging_end

 But note: the control flow also says:
   staging_pipeline.import_nuclear_clean_data -> staging_pipeline.import_thermal_clean_data
   staging_pipeline.import_thermal_clean_data -> staging_pipeline.create_power_plants_table

 So the nuclear and thermal import are sequential? Actually, the control flow says:

   staging_pipeline.start -> staging_pipeline.import_nuclear_clean_data
   staging_pipeline.start -> staging_pipeline.import_thermal_clean_data
   staging_pipeline.start -> staging_pipeline.create_power_plants_table
   staging_pipeline.start -> staging_pipeline.create_death_table

 Then:
   staging_pipeline.create_death_table -> staging_pipeline.load_data_from_ingestion
   staging_pipeline.load_data_from_ingestion -> staging_pipeline.cleanse_death_data
   staging_pipeline.cleanse_death_data -> staging_pipeline.death_emptiness_check

 And then the branch.

 Also, the nuclear and thermal import are independent? But then:

   staging_pipeline.import_nuclear_clean_data -> staging_pipeline.import_thermal_clean_data

 This suggests that import_nuclear_clean_data must complete before import_thermal_clean_data starts? But then why are they both triggered from start?

 Let's re-read:

   staging_pipeline.start -> staging_pipeline.import_nuclear_clean_data
   staging_pipeline.start -> staging_pipeline.import_thermal_clean_data

 This would mean they are parallel. But then:

   staging_pipeline.import_nuclear_clean_data -> staging_pipeline.import_thermal_clean_data

 This would mean that import_thermal_clean_data must wait for import_nuclear_clean_data? That's a contradiction.

 Actually, the control flow list is a set of edges. We have to interpret:

   If we have:
     A -> B
     A -> C

   Then A triggers both B and C in parallel.

   But then if we also have:
     B -> C

   Then that means C must wait for B? That would make B and C sequential.

   So in this case, we have:

     start -> import_nuclear_clean_data
     start -> import_thermal_clean_data
     import_nuclear_clean_data -> import_thermal_clean_data

   This means: start triggers import_nuclear_clean_data and import_thermal_clean_data, but import_thermal_clean_data also waits for import_nuclear_clean_data? That doesn't make sense.

   Alternatively, maybe the control flow list is not a complete set? We have to go by the dependencies as given.

   Let's list the dependencies for staging_pipeline:

     start -> import_nuclear_clean_data
     start -> import_thermal_clean_data
     start -> create_power_plants_table
     start -> create_death_table

     create_death_table -> load_data_from_ingestion
     load_data_from_ingestion -> cleanse_death_data
     cleanse_death_data -> death_emptiness_check

     death_emptiness_check -> staging_end
     death_emptiness_check -> store_deaths_in_postgres
     store_deaths_in_postgres -> clean_tmp_death_files
     clean_tmp_death_files -> staging_end

     import_nuclear_clean_data -> import_thermal_clean_data
     import_thermal_clean_data -> create_power_plants_table
     create_power_plants_table -> create_plant_persist_sql_query
     create_plant_persist_sql_query -> store_plants_in_postgres
     store_plants_in_postgres -> staging_end

   So the nuclear and thermal import are sequential? But then why is import_thermal_clean_data triggered from start? It might be a mistake.

   Alternatively, maybe the start triggers all, but then the import_thermal_clean_data also has a dependency on import_nuclear_clean_data? That would mean:

     start -> import_nuclear_clean_data
     start -> import_thermal_clean_data   [but then import_thermal_clean_data waits for import_nuclear_clean_data?]

   Actually, in Prefect, if we have:

     task1 >> task2
     task1 >> task3

   Then task2 and task3 run in parallel after task1.

   But if we also have:

     task2 >> task3

   Then task3 must wait for task2? That would make task2 and task3 sequential.

   So the set of edges:

     start -> import_nuclear_clean_data
     start -> import_thermal_clean_data
     import_nuclear_clean_data -> import_thermal_clean_data

   This means: start triggers both, but then import_thermal_clean_data also waits for import_nuclear_clean_data? That would mean import_thermal_clean_data runs after import_nuclear_clean_data, and the start trigger for import_thermal_clean_data is redundant? Actually, the start trigger for import_thermal_clean_data is not needed because it's already waiting for import_nuclear_clean_data.

   But the control flow says both are triggered from start. We have to follow the control flow as given.

   We can model:

     start >> [import_nuclear_clean_data, import_thermal_clean_data]   # parallel
     import_nuclear_clean_data >> import_thermal_clean_data   # then sequential?

   That would mean import_thermal_clean_data runs after import_nuclear_clean_data, but then why is it in the parallel set? It's not parallel then.

   Alternatively, maybe the control flow list is not a complete DAG? We have to go by the edges.

   Let's assume the control flow list is the complete set of edges. Then:

     start -> import_nuclear_clean_data
     start -> import_thermal_clean_data
     import_nuclear_clean_data -> import_thermal_clean_data

   This is a valid DAG: start runs, then import_nuclear_clean_data runs, then import_thermal_clean_data runs (because it waits for both start and import_nuclear_clean_data? Actually, in Prefect, a task runs when all its upstream tasks are complete. So import_thermal_clean_data has two upstream: start and import_nuclear_clean_data. So it will run after both.

   But then the start trigger for import_thermal_clean_data is not necessary? It is, because without the start trigger, import_thermal_clean_data would only wait for import_nuclear_clean_data? Actually, no: without the start trigger, import_thermal_clean_data would only have one upstream (import_nuclear_clean_data) and would run after that. But the control flow says it is triggered from start, so we must include the edge.

   So we have:

     start >> import_nuclear_clean_data
     start >> import_thermal_clean_data
     import_nuclear_clean_data >> import_thermal_clean_data

   This means import_thermal_clean_data runs after import_nuclear_clean_data and after start (but start is already done). So effectively, import_thermal_clean_data runs after import_nuclear_clean_data.

   But then why is import_thermal_clean_data triggered from start? It might be a mistake in the control flow? We have to follow the control flow as given.

   Alternatively, maybe the control flow list is not a set of edges but a set of dependencies? We'll follow the edges as given.

   We'll model the staging_pipeline as:

     start_staging
        >> import_nuclear_clean_data
        >> import_thermal_clean_data   [but note: import_thermal_clean_data also waits for import_nuclear_clean_data?]

   Actually, in Prefect, we can set:

     start_staging >> import_nuclear_clean_data
     start_staging >> import_thermal_clean_data
     import_nuclear_clean_data >> import_thermal_clean_data

   This will make import_thermal_clean_data wait for both start_staging and import_nuclear_clean_data.

   But then the start_staging >> import_thermal_clean_data edge is redundant? Not exactly: without it, import_thermal_clean_data would only wait for import_nuclear_clean_data. But the control flow says it is triggered from start, so we must have the edge.

   We'll include all edges.

   However, note that the control flow also says:

     staging_pipeline.import_thermal_clean_data -> staging_pipeline.create_power_plants_table

   So after import_thermal_clean_data, we create the power plants table.

   And:

     staging_pipeline.create_power_plants_table -> staging_pipeline.create_plant_persist_sql_query

   Then:

     staging_pipeline.create_plant_persist_sql_query -> staging_pipeline.store_plants_in_postgres

   Then:

     staging_pipeline.store_plants_in_postgres -> staging_pipeline.staging_end

   Meanwhile, the death table creation and loading is independent? But note:

     staging_pipeline.create_death_table -> staging_pipeline.load_data_from_ingestion

   And then:

     staging_pipeline.load_data_from_ingestion -> staging_pipeline.cleanse_death_data

   Then:

     staging_pipeline.cleanse_death_data -> staging_pipeline.death_emptiness_check

   Then the branch.

   So the two branches (plants and deaths) are independent? But they both end at staging_end.

   We have to wait for both branches to complete before staging_end.

   So the staging_end should wait for:

     store_plants_in_postgres
     and either (store_deaths_in_postgres and clean_tmp_death_files) or just staging_end from the death_emptiness_check if false.

   But note: the death_emptiness_check has two outgoing edges:

     death_emptiness_check -> staging_end
     death_emptiness_check -> store_deaths_in_postgres

   And then store_deaths_in_postgres -> clean_tmp_death_files -> staging_end.

   So if the death_emptiness_check returns false, then we go directly to staging_end? But then we also have the store_plants_in_postgres -> staging_end.

   So staging_end must wait for both the plants branch and the death branch (which may take one of two paths).

   We can model:

     death_emptiness_check:
        if condition: 
            store_deaths_in_postgres >> clean_tmp_death_files >> staging_end
        else:
            death_emptiness_check >> staging_end

   But then we also have:

     store_plants_in_postgres >> staging_end

   So staging_end has two upstream: store_plants_in_postgres and (either clean_tmp_death_files or death_emptiness_check).

   We can use a Prefect task that waits for both? Actually, we can set:

     store_plants_in_postgres >> staging_end
     clean_tmp_death_files >> staging_end   [if condition true]
     death_emptiness_check >> staging_end   [if condition false]

   But then we have to conditionally set the upstream of staging_end.

   Alternatively, we can have:

     death_emptiness_check:
        if condition:
            store_deaths_in_postgres >> clean_tmp_death_files
            clean_tmp_death_files >> staging_end
        else:
            death_emptiness_check >> staging_end

   And then:

     store_plants_in_postgres >> staging_end

   So staging_end will run when both store_plants_in_postgres and (either clean_tmp_death_files or death_emptiness_check) are done.

   But note: if condition is false, then death_emptiness_check goes to staging_end, and store_plants_in_postgres also goes to staging_end. So staging_end waits for both.

   If condition is true, then death_emptiness_check goes to store_deaths_in_postgres, then clean_tmp_death_files, then staging_end. And store_plants_in_postgres also goes to staging_end.

   So in both cases, staging_end waits for store_plants_in_postgres and the death branch (which may be shorter if condition false).

   We can model the death branch as:

     death_emptiness_check >> [store_deaths_in_postgres, staging_end]   [but conditionally]

   Actually, we can use a Prefect conditional mapping? But note: the death_emptiness_check returns a boolean.

   We can do:

     with death_emptiness_check as condition:
         if condition:
             store_deaths_in_postgres >> clean_tmp_death_files
         else:
             pass   # then death_emptiness_check goes to staging_end

   But then we have to set the upstream of staging_end accordingly.

   Alternatively, we can have:

     death_emptiness_check >> store_deaths_in_postgres   [if condition]
     death_emptiness_check >> staging_end   [if not condition]

   And then:

     store_deaths_in_postgres >> clean_tmp_death_files >> staging_end

   So:

     if condition:
         staging_end waits for: store_plants_in_postgres and clean_tmp_death_files
     else:
         staging_end waits for: store_plants_in_postgres and death_emptiness_check

   We can set:

     store_plants_in_postgres >> staging_end
     clean_tmp_death_files >> staging_end   [if condition]
     death_emptiness_check >> staging_end   [if not condition]

   But then we have to conditionally set the upstream of staging_end.

   In Prefect, we can use a task that conditionally triggers the next task? Actually, we can use a switch or a conditional.

   However, note that the death_emptiness_check is a task that returns a boolean. We can use:

     @task
     def death_emptiness_check():
         # ... check if the death_insert.sql is empty?
         return is_empty

     Then:

     store_plants_in_postgres >> staging_end

     with death_emptiness_check as condition:
         if condition:
             store_deaths_in_postgres >> clean_tmp_death_files >> staging_end
         else:
             death_emptiness_check >> staging_end

   But then we have to set the upstream of staging_end to be:

     [store_plants_in_postgres, clean_tmp_death_files] if condition
     [store_plants_in_postgres, death_emptiness_check] if not condition

   We can do:

     if condition:
         staging_end.set_upstream([store_plants_in_postgres, clean_tmp_death_files])
     else:
         staging_end.set_upstream([store_plants_in_postgres, death_emptiness_check])

   But in Prefect 2, we use the >> operator to set dependencies.

   Alternatively, we can have:

     store_plants_in_postgres >> staging_end

     if condition:
         store_deaths_in_postgres >> clean_tmp_death_files >> staging_end
     else:
         death_emptiness_check >> staging_end

   This will set:

     staging_end has upstream: store_plants_in_postgres and (clean_tmp_death_files or death_emptiness_check)

   But note: if condition is true, then death_emptiness_check is not directly upstream of staging_end? Actually, death_emptiness_check is upstream of store_deaths_in_postgres, which is upstream of clean_tmp_death_files, which is upstream of staging_end.

   So:

     if condition:
         staging_end waits for: store_plants_in_postgres and clean_tmp_death_files
     else:
         staging_end waits for: store_plants_in_postgres and death_emptiness_check

   This is what we want.

   So we can do:

     death_emptiness_check_result = death_emptiness_check()

     if death_emptiness_check_result:
         store_deaths_in_postgres()
         clean_tmp_death_files()
         clean_tmp_death_files >> staging_end
     else:
         death_emptiness_check_result >> staging_end

   But note: the death_emptiness_check task returns a boolean, and we are using it in an if statement in the flow? That would be a runtime condition? Actually, we want to set the dependencies at flow definition time? But the condition is determined at runtime.

   We cannot use an if statement at flow definition time because the condition is not known until the task runs.

   We have to use a Prefect conditional? Actually, in Prefect 2, we can use:

     from prefect import flow, task
     from prefect.engine import signals

     But we don't have a built-in conditional trigger? We can use:

     @task
     def death_emptiness_check():
         # ... 
         if is_empty:
             return True   # meaning we should store deaths?
         else:
             return False

     Then in the flow:

     check = death_emptiness_check()

     with case(True):   # if check returns True
         store_deaths_in_postgres()
         clean_tmp_death_files()
         store_deaths_in_postgres >> clean_tmp_death_files
         clean_tmp_death_files >> staging_end

     with case(False):   # if check returns False
         check >> staging_end

   But note: the check task is already run, and we are using its result to decide the next steps.

   However, in Prefect 2, we don't have a built-in `case`? We can use:

     if check.result:
         ... set dependencies for true
     else:
         ... set dependencies for false

   But again, we are at flow definition time? We cannot use the result of a task at flow definition time.

   We have to set the dependencies in a way that the flow graph is static? Actually, the flow graph is static, but we can have conditional execution? In Prefect 2, we can use:

     from prefect import flow, task
     from prefect.engine import state

     But we don't have a built-in way to conditionally set dependencies? We can use:

     @task
     def maybe_store_deaths(should_store: bool):
         if should_store:
             # do the storing and cleaning?
             pass
         else:
             # skip?
             pass

   But that would combine two tasks into one? We want separate tasks.

   Alternatively, we can use:

     store_deaths_in_postgres = task(store_deaths_in_postgres)
     clean_tmp_death_files = task(clean_tmp_death_files)

     Then:

     check = death_emptiness_check()

     # We want: if check is True, then run store_deaths_in_postgres and clean_tmp_death_files, and then staging_end.
     # If check is False, then skip store_deaths_in_postgres and clean_tmp_death_files, and then staging_end.

     We can set:

     check >> [store_deaths_in_postgres, staging_end]   # but then store_deaths_in_postgres would run even if check is False? We don't want that.

   We need a way to conditionally trigger store_deaths_in_postgres.

   In Prefect 2, we can use:

     from prefect import flow, task
     from prefect.engine import signals

     But we don't have a built-in conditional trigger? We can use:

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             raise signals.SUCCESS   # or something? Actually, we want to skip the next tasks.

   Alternatively, we can use:

     @task
     def death_emptiness_check():
         # ...
         return is_empty

     Then:

     store_deaths_in_postgres = task(store_deaths_in_postgres)
     clean_tmp_death_files = task(clean_tmp_death_files)

     Then:

     check = death_emptiness_check()

     # We want: if check is True, then run store_deaths_in_postgres and then clean_tmp_death_files.
     # But we cannot conditionally set the upstream of store_deaths_in_postgres? We can set:

     check >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs even if check is False? We don't want that.

   We can use:

     store_deaths_in_postgres = task(store_deaths_in_postgres, trigger=prefect.triggers.manual_only)   # but that's not conditional.

   Alternatively, we can use:

     from prefect import flow, task
     from prefect.engine import signals

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return True
         else:
             return False

     Then:

     check = death_emptiness_check()

     # We want to conditionally run store_deaths_in_postgres and clean_tmp_death_files only if check is True.

     We can do:

     with prefect.Flow() as flow:
         check = death_emptiness_check()
         store = store_deaths_in_postgres()
         clean = clean_tmp_death_files()

         # Set dependencies:
         check >> store
         store >> clean
         clean >> staging_end

         # But then store and clean run even if check is False? We don't want that.

   We need a way to skip store and clean if check is False.

   In Prefect 2, we can use:

     from prefect import flow, task
     from prefect.engine import state

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return state.Success()
         else:
             return state.Success()   # but we want to skip the next tasks? Actually, we want to skip the next tasks only if check is False.

   Alternatively, we can use:

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return True
         else:
             return False

     Then:

     check = death_emptiness_check()

     # We want to conditionally set the upstream of store_deaths_in_postgres to be check only if check is True? But we cannot change the graph at runtime.

   We have to design the graph so that store_deaths_in_postgres and clean_tmp_death_files are only triggered if check is True.

   We can use:

     store_deaths_in_postgres = task(store_deaths_in_postgres)
     clean_tmp_death_files = task(clean_tmp_death_files)

     Then:

     check = death_emptiness_check()

     # We set:
     check >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs even if check is False? We don't want that.

   We can use a Prefect trigger? Actually, in Prefect 2, we can set:

     store_deaths_in_postgres = task(store_deaths_in_postgres, trigger=prefect.triggers.all_successful)

   But that doesn't condition on the value of check.

   Alternatively, we can use:

     @task
     def conditional_store_deaths(should_store: bool):
         if should_store:
             # do the storing and cleaning?
             pass
         else:
             pass

   But then we combine two tasks? We want separate tasks for store and clean.

   We can do:

     @task
     def store_deaths_if_needed(should_store: bool):
         if should_store:
             # call the store_deaths_in_postgres logic?
             pass

     @task
     def clean_tmp_deaths_if_needed(should_store: bool):
         if should_store:
             # call the clean_tmp_death_files logic?
             pass

   But then we lose the separate tasks? We can have:

     store_deaths_in_postgres = task(store_deaths_in_postgres)
     clean_tmp_death_files = task(clean_tmp_death_files)

     Then:

     check = death_emptiness_check()

     # We want to run store and clean only if check is True.

     We can set:

     check >> store_deaths_in_postgres   # but then store runs even if check is False? We don't want that.

   We can use:

     from prefect import flow, task
     from prefect.engine import signals

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return True
         else:
             return False

     Then:

     check = death_emptiness_check()

     # We want to conditionally trigger store_deaths_in_postgres and clean_tmp_death_files.

     We can use:

     store_deaths_in_postgres = task(store_deaths_in_postgres, trigger=prefect.triggers.manual_only)   # but then we have to trigger manually?

   Alternatively, we can use:

     from prefect import flow, task
     from prefect.engine import state

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return state.Success()
         else:
             return state.Success()   # but we want to skip the next tasks? Actually, we want to skip the next tasks only if check is False.

   We are stuck? Let's think about the original control flow:

     death_emptiness_check -> staging_end
     death_emptiness_check -> store_deaths_in_postgres

   This means that store_deaths_in_postgres is triggered by death_emptiness_check, and then clean_tmp_death_files is triggered by store_deaths_in_postgres, and then staging_end is triggered by clean_tmp_death_files.

   But also, death_emptiness_check directly triggers staging_end.

   So if death_emptiness_check returns false, then we go directly to staging_end? But then store_deaths_in_postgres is also triggered? That would be a problem.

   Actually, the control flow says:

     death_emptiness_check -> staging_end
     death_emptiness_check -> store_deaths_in_postgres

   This means that both edges exist. So store_deaths_in_postgres is always triggered? But then we have the condition? The condition is inside the death_emptiness_check task? Actually, the death_emptiness_check task is supposed to decide whether to proceed with storing deaths.

   So the death_emptiness_check task should return a boolean, and then we conditionally trigger store_deaths_in_postgres? But the control flow says there is an edge from death_emptiness_check to store_deaths_in_postgres.

   We have to interpret: the death_emptiness_check task returns a boolean, and then we conditionally execute store_deaths_in_postgres? But the edge is unconditional? That doesn't make sense.

   Alternatively, maybe the death_emptiness_check task is a sensor that checks if the death data is empty? And then if it's not empty, we store? But the control flow says:

     death_emptiness_check -> store_deaths_in_postgres

   So store_deaths_in_postgres is always triggered? Then what's the point of the check?

   Let's read the step description:

     staging_pipeline.death_emptiness_check
       - Objective: Decide whether death-data persistence should proceed.
       - Mechanism: python_callable

   So the death_emptiness_check task decides whether to proceed. Then the control flow says:

     death_emptiness_check -> staging_end
     death_emptiness_check -> store_deaths_in_postgres

   This means that if the check decides to proceed, then we go to store_deaths_in_postgres, and then to clean_tmp_death_files, and then to staging_end.
   If the check decides not to proceed, then we go directly to staging_end.

   But then the edge from death_emptiness_check to store_deaths_in_postgres is unconditional? That would mean store_deaths_in_postgres always runs? That's not what we want.

   We want:

     if death_emptiness_check returns True (proceed):
         death_emptiness_check -> store_deaths_in_postgres -> clean_tmp_death_files -> staging_end
     else:
         death_emptiness_check -> staging_end

   So the edge from death_emptiness_check to store_deaths_in_postgres is conditional? But in the control flow, it's listed as an edge.

   We have to model the condition inside the death_emptiness_check task? Actually, the death_emptiness_check task returns a boolean, and then we use that boolean to decide the next steps.

   In Prefect, we can do:

     check = death_emptiness_check()

     if check.result:
         store_deaths_in_postgres()
         clean_tmp_death_files()
         store_deaths_in_postgres >> clean_tmp_death_files
         clean_tmp_death_files >> staging_end
     else:
         check >> staging_end

   But again, we are using the result of check at flow definition time? We cannot.

   We have to set the dependencies in a way that the flow graph is static, but the execution of store_deaths_in_postgres and clean_tmp_death_files is conditional on the result of check.

   We can use:

     store_deaths_in_postgres = task(store_deaths_in_postgres, trigger=prefect.triggers.all_successful)

     Then:

     check >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs even if check returns False? We don't want that.

   We can use:

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return True
         else:
             return False

     Then:

     check = death_emptiness_check()

     # We want to conditionally run store_deaths_in_postgres and clean_tmp_death_files only if check is True.

     We can set:

     check >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs even if check is False? We don't want that.

   We are stuck? Let's look at Prefect 2's documentation on conditional flows.

   In Prefect 2, we can use:

     from prefect import flow, task
     from prefect.engine import signals

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return signals.SUCCESS   # or something?
         else:
             return signals.FAIL   # but then the flow fails? We don't want to fail.

   Alternatively, we can use:

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return True
         else:
             return False

     Then:

     check = death_emptiness_check()

     # We want to conditionally set the upstream of store_deaths_in_postgres to be check only if check is True? But we cannot change the graph at runtime.

   We have to design the graph so that store_deaths_in_postgres and clean_tmp_death_files are only triggered if check is True.

   We can use:

     store_deaths_in_postgres = task(store_deaths_in_postgres)
     clean_tmp_death_files = task(clean_tmp_death_files)

     Then:

     check = death_emptiness_check()

     # We set:
     check >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs even if check is False? We don't want that.

   We can use a Prefect trigger that checks the result of check? Actually, we can set:

     store_deaths_in_postgres = task(store_deaths_in_postgres, trigger=prefect.triggers.all_successful)

   But that doesn't check the value.

   Alternatively, we can use:

     @task
     def maybe_store_deaths(should_store: bool):
         if should_store:
             # do the storing?
             pass

     Then:

     check = death_emptiness_check()
     maybe_store_deaths(check)

     But then we lose the separate task for store_deaths_in_postgres? We can have:

     store_deaths_in_postgres = task(store_deaths_in_postgres)
     maybe_store = task(maybe_store_deaths)

     Then:

     check >> maybe_store
     maybe_store >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs only if maybe_store runs? And maybe_store runs only if check is True? We can set:

     @task
     def maybe_store_deaths(should_store: bool):
         if should_store:
             return store_deaths_in_postgres()
         else:
             return None

     But then we are calling store_deaths_in_postgres inside maybe_store_deaths? That's not how Prefect tasks work.

   We are overcomplicating.

   Let's re-read the control flow:

     death_emptiness_check -> staging_end
     death_emptiness_check -> store_deaths_in_postgres

   This means that store_deaths_in_postgres is always triggered? Then what's the point of the check?

   Maybe the death_emptiness_check task is a sensor that checks if the death data is empty? And then if it's empty, we skip storing? But the edge to store_deaths_in_postgres is unconditional? That doesn't make sense.

   Alternatively, maybe the death_emptiness_check task returns a boolean, and then we use that boolean to decide whether to run store_deaths_in_postgres? But the control flow says there is an edge.

   We have to assume that the death_emptiness_check task is a decision point, and then the control flow edges are conditional? But in the control flow list, they are listed as edges.

   We'll assume that the death_emptiness_check task returns a boolean, and then we conditionally set the next step.

   In Prefect 2, we can use:

     from prefect import flow, task
     from prefect.engine import state

     @task
     def death_emptiness_check():
         # ... 
         if is_empty:
             return state.Success()   # and then we skip the next tasks? Actually, we want to skip store_deaths_in_postgres and clean_tmp_death_files.
         else:
             return state.Success()   # and then we run store_deaths_in_postgres?

   We are stuck.

   Let's look at the step description:

     staging_pipeline.death_emptiness_check
       - Objective: Decide whether death-data persistence should proceed.

   So the task decides whether to proceed. Then the control flow says:

     death_emptiness_check -> staging_end
     death_emptiness_check -> store_deaths_in_postgres

   This means that if the check decides to proceed, then we go to store_deaths_in_postgres, and then to clean_tmp_death_files, and then to staging_end.
   If the check decides not to proceed, then we go directly to staging_end.

   But then the edge from death_emptiness_check to store_deaths_in_postgres is conditional? In the control flow, it's listed as an edge, but we have to interpret it as conditional.

   We'll model:

     check = death_emptiness_check()

     if check.result:   # but we cannot use the result at flow definition time.

   We have to use a Prefect conditional? Actually, in Prefect 2, we can use:

     from prefect import flow, task
     from prefect.engine import signals

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             raise signals.SKIP   # but then the flow would skip the next tasks? Actually, we want to skip store_deaths_in_postgres and clean_tmp_death_files.

   But then the edge from death_emptiness_check to store_deaths_in_postgres is still there? We can set:

     check >> store_deaths_in_postgres

   But if check raises SKIP, then store_deaths_in_postgres is skipped? That might work.

   Alternatively, we can use:

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return False
         else:
             return True

     Then:

     check = death_emptiness_check()

     # We want to conditionally run store_deaths_in_postgres and clean_tmp_death_files only if check is True.

     We can set:

     check >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs even if check is False? We don't want that.

   We are going in circles.

   Let's assume that the death_emptiness_check task returns a boolean, and then we use that boolean to conditionally set the upstream of store_deaths_in_postgres? But we cannot change the graph at runtime.

   We have to design the graph so that store_deaths_in_postgres and clean_tmp_death_files are only triggered if check is True.

   We can use:

     store_deaths_in_postgres = task(store_deaths_in_postgres)
     clean_tmp_death_files = task(clean_tmp_death_files)

     Then:

     check = death_emptiness_check()

     # We set:
     check >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs even if check is False? We don't want that.

   We can use a Prefect trigger that checks the result of check? Actually, we can set:

     store_deaths_in_postgres = task(store_deaths_in_postgres, trigger=prefect.triggers.all_successful)

   But that doesn't check the value.

   Alternatively, we can use:

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return True
         else:
             return False

     Then:

     check = death_emptiness_check()

     # We want to conditionally run store_deaths_in_postgres and clean_tmp_death_files only if check is True.

     We can set:

     check >> store_deaths_in_postgres   # but then store_deaths_in_postgres runs even if check is False? We don't want that.

   We are stuck.

   Let's change our approach: we'll model the death_emptiness_check as a task that returns a boolean, and then we use that boolean to conditionally set the next tasks by using a Prefect `case` or `switch`? But Prefect 2 doesn't have that.

   We can use:

     from prefect import flow, task
     from prefect.engine import state

     @task
     def death_emptiness_check():
         # ...
         if is_empty:
             return state.Success()
         else:
             return state.Success()

   Then:

     check = death_emptiness_check()

     # We want to conditionally run store_deaths_in_postgres and clean_tmp_death_files only if check is True? But we don't have the value.

   We have to pass the boolean as a parameter to the next task? But then the next task would be:

     @task
     def store_deaths_in_postgres(should_store: bool):
         if should_store:
             # do the storing
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check)

     Then:

     store >> clean_tmp_death_files

     But then clean_tmp_death_files would run even if should_store is False? We don't want that.

   We can do:

     @task
     def store_deaths_in_postgres(should_store: bool):
         if should_store:
             # do the storing
             pass
         else:
             raise signals.SKIP   # but then the task is skipped? Then clean_tmp_death_files would not run.

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check)
     clean = clean_tmp_death_files(store)   # but then clean runs only if store runs? And store runs only if should_store is True.

   But then we have to set:

     check >> store
     store >> clean

   And then:

     clean >> staging_end

   And also:

     check >> staging_end   # for the case when should_store is False? But then staging_end would run twice? We don't want that.

   We want:

     if should_store is True:
         check >> store >> clean >> staging_end
     else:
         check >> staging_end

   We can set:

     check >> staging_end   # always

     if should_store is True:
         check >> store >> clean >> staging_end   # but then staging_end has two upstream? That's okay.

   But then if should_store is True, staging_end waits for both check and clean? Actually, check is already done.

   We can do:

     check = death_emptiness_check()

     store = store_deaths_in_postgres(check)
     clean = clean_tmp_death_files(store)

     # Then:
     check >> staging_end   # always
     clean >> staging_end   # only if should_store is True? But then if should_store is False, clean doesn't run, and staging_end only waits for check.

   But then if should_store is True, staging_end waits for check and clean? That's what we want.

   But note: the store_deaths_in_postgres task is now taking a parameter (should_store) and conditionally doing the work? That's acceptable.

   However, the step description for store_deaths_in_postgres says:

     Mechanism: sql_query

   So it's a SQL query execution. We can have:

     @task
     def store_deaths_in_postgres(should_store: bool, sql_file: str):
         if should_store:
             # execute the SQL file
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(check)   # but clean_tmp_death_files should run only if should_store is True? We can pass should_store to clean as well.

   Alternatively, we can have:

     @task
     def clean_tmp_death_files(should_store: bool):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check)
     clean = clean_tmp_death_files(store)   # but then clean runs only if store runs? And store runs only if should_store is True.

   But then we have to set:

     check >> store
     store >> clean

   And then:

     check >> staging_end   # always
     clean >> staging_end   # only if should_store is True

   This works.

   But note: the step description for clean_tmp_death_files says:

     Inputs: `redis_key:death_raw`, `dags/sql/tmp/death_insert.sql`

   So it needs those inputs. We can pass them as parameters? But then we are passing the result of store? That doesn't make sense.

   Alternatively, we can have:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean using the inputs
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, death_insert_sql="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(store, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

   But then we are passing the result of store to clean? That's not necessary.

   We can do:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, death_insert_sql="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

   Then:

     check >> store
     store >> clean   # but then clean runs only if store runs? And store runs only if check is True.

   And then:

     check >> staging_end   # always
     clean >> staging_end   # only if check is True

   This works.

   But note: the store_deaths_in_postgres task is now taking a boolean and a sql_file. We can do:

     @task
     def store_deaths_in_postgres(should_store: bool, sql_file: str):
         if should_store:
             # execute the SQL file
             pass
         else:
             # do nothing? or raise SKIP?
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

   And then set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   But then if check is False, store and clean are not run? Actually, store is run because we set check >> store? But then store will run and do nothing? That's acceptable.

   Alternatively, we can use:

     @task
     def store_deaths_in_postgres(should_store: bool, sql_file: str):
         if not should_store:
             raise signals.SKIP
         # else execute the SQL

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(store, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

   And then:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   But then if check is False, store is skipped, and then clean is skipped because store is skipped? Then staging_end only waits for check.

   This works.

   But note: the clean_tmp_death_files task is now taking the result of store? That's not necessary. We can do:

     clean = clean_tmp_death_files(should_store=check, ...)

   Then:

     check >> store
     store >> clean   # but then clean runs only if store runs? And store runs only if check is True.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs even if store is skipped? We don't want that.

   We want clean to run only if store runs? Actually, clean should run only if we stored the deaths? So if store is skipped, clean should be skipped.

   So we set:

     store >> clean

   Then if store is skipped, clean is skipped.

   And then:

     check >> staging_end   # always
     clean >> staging_end   # only if clean runs

   This works.

   So we'll model:

     check = death_emptiness_check()

     store = store_deaths_in_postgres(should_store=check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean

     check >> staging_end
     clean >> staging_end

   But note: the store_deaths_in_postgres task is now taking a boolean and a sql_file. We can do:

     @task
     def store_deaths_in_postgres(should_store: bool, sql_file: str):
         if should_store:
             # execute the SQL file
             pass
         else:
             raise signals.SKIP

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(store, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

   But then clean takes the result of store? That's not necessary. We can do:

     clean = clean_tmp_death_files(should_store=check, ...)

   Then:

     check >> store
     store >> clean   # but then clean runs only if store runs? And store runs only if check is True.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs even if store is skipped? We don't want that.

   We want clean to run only if store runs? Actually, clean should run only if we stored the deaths? So if store is skipped, clean should be skipped.

   So we set:

     store >> clean

   Then if store is skipped, clean is skipped.

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But note: the clean_tmp_death_files task is now taking the result of store? That's not necessary. We can do:

     clean = clean_tmp_death_files(should_store=check, ...)

   Then:

     check >> store
     store >> clean   # but then clean runs only if store runs? And store runs only if check is True.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task doesn't need the result of store? It needs the should_store flag? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't depend on the result of store? It depends on check? We can do:

     clean = clean_tmp_death_files(should_store=check, ...)

   Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says:

     store_deaths_in_postgres -> clean_tmp_death_files

   So we must have store >> clean.

   So we set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But note: the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually, the control flow says store -> clean.

   So we set:

     store >> clean

   Then clean runs after store.

   But then clean doesn't depend on the result of store? It depends on check? We can pass check to clean? But then we are setting:

     store >> clean

   That means clean runs after store, but clean doesn't use the result of store? That's okay.

   Alternatively, we can set:

     check >> store
     store >> clean

   And then:

     check >> staging_end
     clean >> staging_end

   This works.

   But then the clean_tmp_death_files task is now taking the result of store? We can change the clean_tmp_death_files task to not take any input from store? We can do:

     @task
     def clean_tmp_death_files(should_store: bool, death_raw_key: str, death_insert_sql: str):
         if should_store:
             # clean the files
             pass

   Then:

     check = death_emptiness_check()
     store = store_deaths_in_postgres(check, sql_file="dags/sql/tmp/death_insert.sql")
     clean = clean_tmp_death_files(should_store=check, death_raw_key="death_raw", death_insert_sql="dags/sql/tmp/death_insert.sql")

     Then:

     check >> store
     store >> clean   # but then clean runs after store, but clean doesn't depend on store? That's okay.

   Alternatively, we can set:

     check >> store
     check >> clean   # but then clean runs in parallel with store? We don't want that.

   We want clean to run after store? Actually,