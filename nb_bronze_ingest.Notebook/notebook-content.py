# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_bronze_ingest (Session 2): load only the new batches
# **What changed since Session 1**
# - No hardcoded names: lakehouses and folders come from `vl_riverbend`, the table list from `etl_config`.
# - **Incremental** (default): read only batch folders newer than the bronze watermark and **append** them.
# - **Full**: re-read every file ever received (Session 1 files + all batches) and **overwrite**, the Session 1 behaviour.
# - New audit column `_batch_id`; every table is logged in `etl_run_log`.
# 
# Bronze is still raw: every column stays text, nothing is cleaned here.

# PARAMETERS CELL ********************

run_id = 'manual'       # the pipeline passes @pipeline().RunId
load_mode = 'config'    # config = each table's load_type in etl_config | full | incremental (override for this run)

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

# Cell 1: decide which files to read for one table.
RUN_ID = resolve_run_id(run_id)


def list_batch_folders():
    """Batch folders under the incremental landing folder, oldest first (names are YYYY-MM-DD)."""
    root = files_path(SETTINGS['incremental_folder'])
    if not path_exists(root):                                                 # no batch sent yet
        return []
    names = [e.name.strip('/') for e in notebookutils.fs.ls(root) if e.isDir]
    return sorted(n for n in names if BATCH_FOLDER_PATTERN.match(n))           # ignore anything else


def source_files(config_row, load_type, watermark):
    """Return (paths to read, batches covered). Full = every file; incremental = batches after the watermark."""
    batches = list_batch_folders()
    if load_type == 'incremental':
        batches = [b for b in batches if watermark is None or b > watermark]   # only what we have not read yet
    paths = []
    if load_type == 'full':                                                   # full also re-reads the Session 1 file
        initial = files_path(f"{SETTINGS['landing_folder']}/{config_row['source_file']}")
        paths += [initial] if path_exists(initial) else []
    for batch in batches:                                                     # a batch may not contain every file
        candidate = files_path(f"{SETTINGS['incremental_folder']}/{batch}/{config_row['source_file']}")
        paths += [candidate] if path_exists(candidate) else []
    return paths, batches

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: read the files exactly as they arrived and add the audit columns.
def read_raw(paths):
    """Read CSVs as text and add _ingested_at, _source_file and _batch_id."""
    batch_from_path = F.regexp_extract(F.col('_source_file'), r'/(\d{4}-\d{2}-\d{2})/[^/]+$', 1)
    return (spark.read.format('csv')
            .option('header', True)
            .option('inferSchema', False)                                     # keep everything as text
            .load(paths)
            .withColumn('_ingested_at', F.current_timestamp())                # when did we load it?
            .withColumn('_source_file', F.col('_metadata.file_path'))         # which file did it come from?
            .withColumn('_batch_id', F.when(batch_from_path == '', F.lit(INITIAL_BATCH_ID)).otherwise(batch_from_path)))


def ingest_to_bronze(config_row, load_type):
    """Load one table: append new batches (incremental) or rebuild from every file (full)."""
    table, started = config_row['table_name'], now_utc()
    if load_type == 'incremental' and not table_exists('bronze', table):    # very first load: nothing to append to
        logger.info('bronze.%s does not exist yet: first load runs in full', table)
        load_type = 'full'
    watermark = get_watermark(table, 'bronze')
    paths, batches = source_files(config_row, load_type, watermark)
    if not paths:                                                             # nothing new: skip, do not fail
        log_run(RUN_ID, 'bronze', table, load_type, 'skipped', started, watermark_from=watermark,
                watermark_to=watermark, message='no new files')
        return
    df = read_raw(paths).cache()                                              # read once, use for count and write
    rows = df.count()
    write_table(df, 'bronze', table, mode='overwrite' if load_type == 'full' else 'append')
    df.unpersist()
    new_watermark = max(batches) if batches else (watermark if load_type == 'incremental' else INITIAL_BATCH_ID)
    set_watermark(table, 'bronze', new_watermark, RUN_ID)                     # only after the write succeeded
    log_run(RUN_ID, 'bronze', table, load_type, 'succeeded', started, rows_read=rows, rows_inserted=rows,
            watermark_from=watermark, watermark_to=new_watermark, message=f'{len(paths)} file(s)')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: run every active table in etl_config. One failure does not stop the others, but fails the run.
failures = []
for config_row in read_config():
    load_type = resolve_load_type(config_row, load_mode)
    try:
        ingest_to_bronze(config_row, load_type)
    except Exception as exc:
        failures.append(config_row['table_name'])
        log_run(RUN_ID, 'bronze', config_row['table_name'], load_type, 'failed', now_utc(), message=str(exc))

show_run_log(RUN_ID)
raise_if_failures(failures)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: look at what bronze holds now, rows per batch for each table.
for table in [c['table_name'] for c in read_config()]:
    print(table)
    display(read_table('bronze', table).groupBy('_batch_id').count().orderBy('_batch_id'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
