# Medallion

Riverbend medallion workshop on Microsoft Fabric. This repo is synced to the workspace with Fabric Git integration.

## Fabric items

| Item | Session | Notes |
|---|---|---|
| `lh_bronze`, `lh_silver`, `lh_gold` | 1 | Lakehouses, schemas enabled |
| `nb_generate_raw_data` | 1 | Writes the four AMS export files to `Files/landing` |
| `nb_bronze_ingest`, `nb_silver_clean`, `nb_gold_model` | 1, changed in 2 | Incremental bronze and silver, logged gold |
| `pl_riverbend_medallion` | 1, changed in 2 | Not in Git yet (see below) |
| `sm_riverbend_membership`, `rpt_riverbend_membership` | 1 | Not in Git yet (see below) |
| `vl_riverbend` | 2, new | Variable library: lakehouse names and folders |
| `nb_common` | 2, new | Shared helpers; creates the `etl_` control tables on first run |
| `nb_generate_increment` | 2, new | Writes one daily batch of new and changed rows |
| `nb_cdf_explore` | 2, new | Change data feed and time travel |

The pipeline, semantic model and report reference other items by their workspace IDs, so their Git specs are added once those IDs are known.

## Order to run (empty workspace)

1. **Source control**, **Update all**.
2. Run `nb_generate_raw_data`.
3. Run `nb_bronze_ingest`, `nb_silver_clean`, `nb_gold_model` (the first run loads everything in full).
4. Session 2 demo: run `nb_generate_increment`, then bronze, silver, gold again.

## Other folders

- `session2/booklet/index.html`: the Session 2 booklet.
- `session2/import/`: the notebooks as `.ipynb`, for learners.
- `session2/src/`: notebook sources. After editing, run `python session2/tools/build.py` to regenerate the notebook items, the `.ipynb` files and the booklet code.
