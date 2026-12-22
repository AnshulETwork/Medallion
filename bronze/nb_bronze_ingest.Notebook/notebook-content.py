# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "acb5b9a2-b1ca-45ed-8252-dcda33b8094c",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "6fcf52f1-3dbf-4087-9a56-e60862c050dd",
# META       "known_lakehouses": [
# META         {
# META           "id": "acb5b9a2-b1ca-45ed-8252-dcda33b8094c"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_bronze_ingest (Session 2): load only the new batches
# **What changed since Session 1**
# - No hardcoded names: lakehouses and folders come from `vl_riverbend`, the table list from `etl_config`.
# - **Incremental**: read only the batch folders newer than the watermark and **append** them.
# - **Full**: re-read every file ever received (Session 1 files + all batches) and **overwrite**.
# - The first run is always full (no table or no watermark yet). Every table is logged in `etl_run_log`.
# 
# Bronze is still raw: every column stays text, nothing is cleaned here.

# PARAMETERS CELL ********************

run_id = 'manual'       # the pipeline passes @pipeline().RunId
load_mode = 'config'    # config = each table's load_type in etl_config | full | incremental

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_common

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 1: which batches to read, and where each file is.
RUN_ID = resolve_run_id(run_id)                                           # one id for every log row of this run


def batch_folders():
    """Batch folder names under Files/landing/incremental, oldest first."""
    root = files_path(SETTINGS['incremental_folder'])                     # e.g. .../Files/landing/incremental
    if not path_exists(root):                                             # no batch has arrived yet
        return []
    names = [entry.name.strip('/') for entry in notebookutils.fs.ls(root)]   # every folder name in it
    return sorted(n for n in names if BATCH_FOLDER_PATTERN.match(n))      # keep YYYY-MM-DD names, oldest first


def batch_file(batch, source_file):
    """Path of a table's file in a batch. The Session 1 file sits in the landing folder itself."""
    if batch == INITIAL_BATCH:                                            # the Session 1 file?
        return files_path(f"{SETTINGS['landing_folder']}/{source_file}")              # Files/landing/members.csv
    return files_path(f"{SETTINGS['incremental_folder']}/{batch}/{source_file}")      # .../2026-11-15/members.csv

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: load one table.
def read_batch(path, batch):
    """Read one CSV exactly as it arrived (all text) and add the audit columns."""
    return (spark.read.option('header', True).csv(path)                   # header row = column names
            .withColumn('_ingested_at', F.current_timestamp())            # when we loaded it
            .withColumn('_source_file', F.lit(path))                      # which file it came from
            .withColumn('_batch_id', F.lit(batch)))                       # which batch it belongs to


def load_bronze(config_row, load_type):
    """Full: read every batch and overwrite. Incremental: read batches after the watermark and append."""
    table = config_row.table_name                                         # e.g. members
    watermark = get_watermark(table, 'bronze')                            # last batch loaded, or None
    if watermark is None or not table_exists('bronze', table):            # first run: nothing to append to
        load_type = 'full'                                                # so this run is full
    if load_type == 'full':                                               # which batches to read
        batches = [INITIAL_BATCH] + batch_folders()                       # everything ever received
    else:
        batches = [b for b in batch_folders() if b > watermark]           # only batches newer than the bookmark
    batches = [b for b in batches if path_exists(batch_file(b, config_row.source_file))]   # skip missing files
    logger.info('bronze.%s: %s load, watermark %s, batches to read %s', table, load_type, watermark, batches)  # what this run will do
    if not batches:                                                       # nothing new: log it, do not fail
        log_run(RUN_ID, 'bronze', table, load_type, 'skipped', message='no new files')
        return

    df = read_batch(batch_file(batches[0], config_row.source_file), batches[0])  # read the first batch
    for batch in batches[1:]:                                             # stack the other batches under the first
        df = df.unionByName(read_batch(batch_file(batch, config_row.source_file), batch), allowMissingColumns=True)  # add the next batch below it (columns matched by name)
    rows = df.count()                                                     # rows read in this run

    write_table(df, 'bronze', table, 'overwrite' if load_type == 'full' else 'append')  # full = rebuild, incremental = add rows
    set_watermark(table, 'bronze', batches[-1])                           # bookmark = newest batch, after the write
    log_run(RUN_ID, 'bronze', table, load_type, 'succeeded', read=rows, inserted=rows, message=f'batches {batches}')  # record the result in etl_run_log

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: load every active table in etl_config.
run_all_tables('bronze', RUN_ID, load_mode, load_bronze)                  # the loop itself lives in nb_common (Cell 5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: what bronze holds now: rows per batch for each table.
for config_row in read_config():                                          # every active table
    print(config_row.table_name)                                          # table name as a heading
    display(read_table('bronze', config_row.table_name).groupBy('_batch_id').count().orderBy('_batch_id'))  # rows per batch, oldest first

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
