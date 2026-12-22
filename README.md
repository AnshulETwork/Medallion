# Medallion

Riverbend medallion workshop on Microsoft Fabric. This repo is connected to the workshop workspace through Fabric Git integration.

## Session 2: incremental loading and production practices

| Path | What it is | Synced to Fabric? |
|---|---|---|
| `nb_common.Notebook/` | Shared settings, logging and helpers (`%run nb_common`) | Yes, new item |
| `nb_setup_incremental.Notebook/` | Run once: control tables, watermarks, change data feed | Yes, new item |
| `nb_generate_increment.Notebook/` | Simulates the AMS: one daily batch of new and changed rows | Yes, new item |
| `nb_cdf_explore.Notebook/` | Hands-on with the Delta change data feed and time travel | Yes, new item |
| `session2/updated_notebooks/` | New content for `nb_bronze_ingest`, `nb_silver_clean`, `nb_gold_model` | No, staged (see below) |
| `session2/import/*.ipynb` | Every notebook, for learners to import into their own workspace | No |
| `session2/booklet/index.html` | The Session 2 booklet | No |
| `session2/src/*.py` | **Source of truth** for all notebooks | No |
| `session2/tools/build.py` | Generates the items, the `.ipynb` files and the booklet from `src` | No |

Fabric only treats folders with a `.platform` file as items, so everything under `session2/` is ignored by the sync.

### Sync the workspace (presenter)

1. **Commit the existing items first.** In the workspace, open **Source control**, select every item (the four Session 1 notebooks, the pipeline, lakehouses, semantic model and report) and **Commit**. Until then the Session 1 items are not in Git.
2. Pull that commit locally, then copy each file from `session2/updated_notebooks/<name>.Notebook/notebook-content.py` over the committed `<name>.Notebook/notebook-content.py`. Keep the committed `.platform` files, because they hold the item ids the pipeline points to.
3. Push, then in the workspace open **Source control** and select **Update all**. The four new notebooks are created and the three changed ones are updated.
4. Create the variable library `vl_riverbend` (booklet Step 2.1) and update the pipeline (booklet Step 8).

The changed notebooks are staged rather than committed as items because the workspace already has items with those names that are not in Git yet. Adding them as new items would cause a name conflict on sync.

### Change a notebook

Edit `session2/src/<name>.py`, then run:

```
python session2/tools/build.py
```

The build checks the syntax of every code cell and regenerates the items, the `.ipynb` files and the booklet's code blocks, so all three always match. Edit the booklet text in `session2/booklet/booklet.template.html`, never `index.html`.
