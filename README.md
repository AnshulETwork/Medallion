# Medallion

Riverbend medallion workshop on Microsoft Fabric (Session 1 and Session 2). This repo is connected to the workshop workspace through Fabric Git integration.

## What is in the repo

| Path | What it is |
|---|---|
| `lh_bronze.Lakehouse/`, `lh_silver.Lakehouse/`, `lh_gold.Lakehouse/` | The three lakehouses (schemas enabled, default schema `dbo`). Git holds the items, not the data. |
| `nb_common.Notebook/` | Shared settings, logging and helpers (`%run nb_common`) |
| `nb_generate_raw_data.Notebook/` | Session 1 source files: four messy AMS exports in `Files/landing` |
| `nb_setup_incremental.Notebook/` | Run once: control tables, watermarks, change data feed |
| `nb_generate_increment.Notebook/` | Simulates the AMS: one daily batch of new and changed rows |
| `nb_bronze_ingest.Notebook/`, `nb_silver_clean.Notebook/`, `nb_gold_model.Notebook/` | The medallion, Session 2 versions (incremental bronze and silver, logged gold) |
| `nb_cdf_explore.Notebook/` | Hands-on with the Delta change data feed and time travel |
| `nb_deploy_pipeline.Notebook/` | Presenter, run once: creates `pl_riverbend_medallion` |
| `nb_deploy_semantic_model.Notebook/` | Presenter, run once: creates `sm_riverbend_membership` |
| `session2/booklet/index.html` | The Session 2 booklet |
| `session2/import/*.ipynb` | Every notebook, for learners to import into their own workspace |
| `session2/src/*.py` | **Source of truth** for all notebooks |
| `session2/tools/build.py` | Generates the notebook items, the `.ipynb` files and the booklet from `src` |

Fabric only treats folders with a `.platform` file as items, so everything under `session2/` is ignored by the sync.

## Build the workspace from empty (presenter)

| # | Do this | Result |
|---|---|---|
| 1 | Workspace, **Source control**, **Update all** | 3 lakehouses and 10 notebooks |
| 2 | Optional: create the variable library `vl_riverbend` (booklet Step 2.1) | Settings come from the library instead of the fallback values |
| 3 | Run `nb_generate_raw_data` | `Files/landing` holds the four Session 1 CSV files |
| 4 | Run `nb_setup_incremental` | `etl_config`, `etl_watermark`, `etl_run_log` in `lh_bronze` |
| 5 | Run `nb_deploy_pipeline` | `pl_riverbend_medallion` with the `load_mode` parameter |
| 6 | Run the pipeline (keep `load_mode` = `config`) | The first run sees no tables and loads everything in full: bronze, silver (change data feed on) and gold, the Session 1 end state |
| 7 | Run `nb_deploy_semantic_model` | `sm_riverbend_membership` with 6 relationships and 6 measures |
| 8 | Build the report by hand (Session 1 booklet, Step 6.4) | `rpt_riverbend_membership` |
| 9 | Pipeline, **Schedule**: daily | As in Session 1, Step 7.6 |
| 10 | **Source control**, **Commit** | The pipeline, model and report are in Git too |

The workspace is now at the Session 1 end state, plus the Session 2 setup. The session demo starts at booklet Step 4: run `nb_generate_increment`, then the pipeline.

## Change a notebook

Edit `session2/src/<name>.py`, then run:

```
python session2/tools/build.py
```

The build checks the syntax of every code cell and regenerates the items, the `.ipynb` files and the booklet's code blocks, so all three always match. Edit the booklet text in `session2/booklet/booklet.template.html`, never `index.html`. If you edit a notebook in Fabric and commit it, copy the change back into `session2/src` before the next build, or the build will overwrite it.
