# Medallion

Riverbend medallion workshop on Microsoft Fabric. This repo is synced to the workspace with Fabric Git integration; each folder below becomes a workspace folder: one per medallion layer, plus `shared` for helper notebooks.

```
Medallion/
├── bronze/
│   ├── lh_bronze.Lakehouse            raw files (Files/landing), raw tables, etl_ control tables
│   └── nb_bronze_ingest               Session 1, changed in 2: append only new batches
├── silver/
│   ├── lh_silver.Lakehouse            cleaned tables and reject tables
│   └── nb_silver_clean                Session 1, changed in 2: clean new rows, then MERGE
├── gold/
│   ├── lh_gold.Lakehouse              star schema and member engagement
│   ├── nb_gold_model                  Session 1, changed in 2: full rebuild, logged
│   ├── sm_riverbend_membership        Session 1: Direct Lake model, relationships and measures
│   └── rpt_riverbend_membership       Session 1: Riverbend Membership Overview (Jose's three questions)
├── shared/
│   ├── nb_common                      Session 2: shared helpers; creates the etl_ control tables
│   ├── nb_generate_raw_data           Session 1: the four AMS export files
│   ├── nb_generate_increment          Session 2: one daily batch of new and changed rows
│   └── nb_cdf_explore                 Session 2: change data feed and time travel
├── pl_riverbend_medallion.DataPipeline   Bronze → Silver → Gold, load_mode parameter
├── vl_riverbend.VariableLibrary          lakehouse names and folders (no hardcoded values)
└── workshop/                          not a Fabric item, ignored by the sync
    ├── booklet/                       the Session 2 booklet (index.html is generated)
    ├── import/                        the notebooks as .ipynb, for learners
    ├── src/                           notebook sources (edit these)
    └── tools/build.py                 regenerates the notebooks, import/ and the booklet code
```

The semantic model reads `lh_gold` with Direct Lake on OneLake. Its source is set in `gold/sm_riverbend_membership.SemanticModel/definition/expressions.tmdl` (ET_POC workspace id and `lh_gold` id); change both ids to point it at another workspace.

## Run order (empty workspace)

1. **Source control**, **Update all**.
2. Run `nb_generate_raw_data`.
3. Run `pl_riverbend_medallion` (`load_mode` = `config`). The first run finds no tables and loads everything in full.
4. Open `rpt_riverbend_membership`. If the model shows no data, open `sm_riverbend_membership` and select **Refresh**.
5. Session 2 demo: run `nb_generate_increment`, then the pipeline again, then refresh the report.

## Change a notebook

Edit `workshop/src/<name>.py`, then run `python workshop/tools/build.py`. It checks every code cell and regenerates the notebook items, the `.ipynb` files and the booklet's code blocks, so they always match.
