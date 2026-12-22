# Medallion

Riverbend medallion workshop on Microsoft Fabric. This repo is synced to the workspace with Fabric Git integration; each top-level Fabric folder below becomes a workspace folder.

```
Medallion/
├── lakehouses/                     Session 1
│   ├── lh_bronze.Lakehouse         raw files (Files/landing) and raw tables, plus the etl_ control tables
│   ├── lh_silver.Lakehouse         cleaned tables and reject tables
│   └── lh_gold.Lakehouse           star schema and member engagement
├── config/                         Session 2
│   └── vl_riverbend.VariableLibrary   lakehouse names and folders (no hardcoded values)
├── notebooks/
│   ├── nb_generate_raw_data        Session 1: the four AMS export files
│   ├── nb_bronze_ingest            Session 1, changed in 2: append only new batches
│   ├── nb_silver_clean             Session 1, changed in 2: clean new rows, then MERGE
│   ├── nb_gold_model               Session 1, changed in 2: full rebuild, logged
│   ├── nb_common                   Session 2: shared helpers; creates the etl_ control tables
│   ├── nb_generate_increment       Session 2: one daily batch of new and changed rows
│   └── nb_cdf_explore              Session 2: change data feed and time travel
├── pipelines/
│   └── pl_riverbend_medallion      Session 1, changed in 2: Bronze → Silver → Gold, load_mode parameter
└── workshop/                       not a Fabric item, ignored by the sync
    ├── booklet/                    the Session 2 booklet (index.html is generated)
    ├── import/                     the notebooks as .ipynb, for learners
    ├── src/                        notebook sources (edit these)
    └── tools/build.py              regenerates notebooks/, import/ and the booklet code
```

The semantic model and report (Session 1, Step 6) are built in the workspace and committed from **Source control**; they will appear under `reporting/`.

## Run order (empty workspace)

1. **Source control**, **Update all**.
2. Run `nb_generate_raw_data`.
3. Run `pl_riverbend_medallion` (`load_mode` = `config`). The first run finds no tables and loads everything in full.
4. Session 2 demo: run `nb_generate_increment`, then the pipeline again.

## Change a notebook

Edit `workshop/src/<name>.py`, then run `python workshop/tools/build.py`. It checks every code cell and regenerates the notebook items, the `.ipynb` files and the booklet's code blocks, so they always match.
