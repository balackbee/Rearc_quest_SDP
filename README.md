# BLS Productivity , US Population pipeline

Databricks project built with a **Spark Declarative Pipeline** (Bronze → Silver → Gold) and a **Lakeflow job**,
packaged as a **Declarative Automation Bundle** (formerly Databricks Asset Bundle) so it can be deployed into any
Unity Catalog-enabled workspace with one command.

## (what Gold tables contains `<catalog>.gold`)

 Table                                   Question 

| `gold_population_stats`              | Mean and standard deviation of annual US population, 2013–2018 inclusive 
| `gold_series_best_year`              | For every BLS series: the year with the largest sum of quarterly values, with a readable label 
| `gold_prs30006032_q01_population`    | PRS30006032, Q01: value per year with that year's population where available 
| `qa_sql_vs_pyspark`                  | Proof that the Spark SQL (primary) and PySpark (alternative) logic agree 

## Repository layout

```
databricks.yml                     bundle: variables, job Quest_lakeflow, pipeline Rearc_quest_SDP
.github/workflows/bundle-ci.yml    CI: syntax check; validate/deploy when workspace secrets are set
setup/00_setup_catalog.py          job task 1: catalog, bronze/silver/gold schemas, landing Volume
ingestion/01_ingest_raw.py         job task 2: BLS files + population API -> Volume; sets files_changed
transformations/                   the Spark Declarative Pipeline (only these four files)
  bronze.py                        Bronze materialized views (header-based names, values unchanged)
  silver.py                        Silver materialized views (trimmed, typed, flags, expectations)
  gold_questions.sql               Gold answers in Spark SQL (primary)
  gold_pyspark.py                  Gold answers in PySpark (alternative) + qa_sql_vs_pyspark
permissions/grant_read_access.sql  read-only access to Gold for an analyst
```

## Job flow (job `Quest_lakeflow`)

```
Quest_lake_flow_catalog -> ingest_raw -> Check_changes (files_changed == true?) --true--> FINAL_SDP (pipeline Rearc_quest_SDP)
                                                    └── false: FINAL_SDP excluded, nothing reloaded
```
##  summary of the job we created you can see i nthe project run docs
Quest_lake_flow_catalog -> contains he catalog_setup notebok file reposnsible for the creation of the catalog, volume and respective schema
ingest_raw -> note book file contains the codeto  pulls the files from the the URL and load in the volume(if tere is no change in the file at source it wont pull again simple compelte the job with success and print the ingestion summary msg)
Check_changes -> check if there is no change in thhe file it will set the value as false and exclude the SDP executio which is repossible for the table creation in broze, silver and gold layer based on the problem logic.
FINAL_SDP -> This is the heart of the application which applies the logic to find the answer of the three problesm using the medallion architecture, and the gold layer  tables contains the final results(to claculate the results all files are not needed so we created the bronze table for the files that is needed to calculate the result)



Job parameters: `catalog`, `contact`, `force_pipeline` (`true` rebuilds even if no file changed).

## Requirements

- A Databricks workspace with Unity Catalog and serverless compute (Databricks Free Edition works).
- Permission to create a catalog, **or** an existing catalog you own (set the `catalog` variable to it,
  e.g. `workspace` on Free Edition).
- Outbound internet access from serverless compute (to download.bls.gov and honolulu-api.datausa.io).

## Deploy and run: option A, Databricks CLI (from your machine)

```bash

databricks auth login --host https://<your-workspace-url>


databricks bundle validate
databricks bundle deploy -t dev --var="contact=Your Name (you@example.com)"
databricks bundle run    -t dev quest_lakeflow


## process to run in your worksapce
1. **Workspace → Create → Git folder**, paste this repository's URL.
2. Open `databricks.yml` and set the `contact` variable's `default` to your name and email
   (and `catalog` if you cannot create `sdp_dev_catalog`).
3. Open the **Deployments** panel for the bundle, choose target `dev`, click **Deploy**.
4. Run the job `[dev] Quest_lakeflow` from the Deployments panel or **Jobs & Pipelines**.

## Check the results

```sql
SELECT * FROM sdp_dev_catalog.gold.gold_population_stats;
SELECT * FROM sdp_dev_catalog.gold.gold_series_best_year ORDER BY series_id;
SELECT * FROM sdp_dev_catalog.gold.gold_prs30006032_q01_population ORDER BY year;
SELECT * FROM sdp_dev_catalog.gold.qa_sql_vs_pyspark;   -- mismatched_rows = 0
```

Run the job a second time: `ingest_raw` reports everything unchanged, `Check_changes` is false and `FINAL_SDP` is excluded.

## Clean up

```bash
databricks bundle destroy -t dev   # removes the job and pipeline (and the pipeline's tables)
```
The catalog, schemas and Volume are created by the setup task, not the bundle; drop them manually if needed.

**USED AI** here to draft this readme documents , and to optmize the code and make it more robust.

For detail execution flow and output of the pipeline you can download the ** "document Rearc_quest_challenge.docx" **
