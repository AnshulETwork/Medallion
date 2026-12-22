# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_setup_incremental: run once to switch Riverbend to incremental loading
# Safe to run again: it only creates what is missing. Works in a workspace with Session 1 data **or** an empty one.
# 
# 1. Looks for your Session 1 tables (in an empty workspace the first pipeline run creates them, in full).
# 2. Creates the control tables in `lh_bronze`: **etl_config** (what to load), **etl_watermark** (where each table left off), **etl_run_log** (audit trail).
# 3. Adds a `_batch_id` audit column to the bronze tables.
# 4. Sets the starting watermarks, so the Session 1 data is treated as already processed.
# 5. Turns on the **change data feed (CDF)** for the silver tables.

# PARAMETERS CELL ********************

reset_config = False    # True = rewrite etl_config from the seed rows below (your edits are lost)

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

# Cell 1: the seed rows for etl_config. This is data, not code: after setup you edit the TABLE.
CONFIG_COLUMNS = 'table_name string, source_file string, business_key string, load_type string, load_order int, is_active boolean, description string'
CONFIG_SEED = [
    ('members',       'members.csv',       'member_id',       'incremental', 1, True, 'One row per member'),
    ('events',        'events.csv',        'event_id',        'incremental', 1, True, 'One row per event'),
    ('registrations', 'registrations.csv', 'registration_id', 'incremental', 2, True, 'Who signed up for which event'),
    ('dues_payments', 'dues_payments.csv', 'payment_id',      'incremental', 2, True, 'Annual dues paid by members'),
]
DATA_TABLES = [row[0] for row in CONFIG_SEED]

EXISTING_BRONZE = [t for t in DATA_TABLES if table_exists('bronze', t)]   # Session 1 tables already loaded
EXISTING_SILVER = [t for t in DATA_TABLES if table_exists('silver', t)]
logger.info('Existing tables: bronze %s | silver %s', EXISTING_BRONZE, EXISTING_SILVER)
if not EXISTING_BRONZE:
    logger.info('No data tables yet: only the control tables are created. The first pipeline run loads everything in full.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: create the three control tables (only if missing).
WATERMARK_COLUMNS = 'table_name string, layer string, watermark_value string, updated_at timestamp, run_id string'

try:
    if reset_config or not table_exists('bronze', CONFIG_TABLE):              # never overwrite edits by accident
        write_table(spark.createDataFrame(CONFIG_SEED, CONFIG_COLUMNS), 'bronze', CONFIG_TABLE, 'overwrite')
        logger.info('Created %s with %d rows', CONFIG_TABLE, len(CONFIG_SEED))
    else:
        logger.info('%s already exists, left unchanged (set reset_config = True to rewrite it)', CONFIG_TABLE)

    if not table_exists('bronze', WATERMARK_TABLE):
        write_table(spark.createDataFrame([], WATERMARK_COLUMNS), 'bronze', WATERMARK_TABLE, 'overwrite')
        logger.info('Created %s', WATERMARK_TABLE)

    if not table_exists('bronze', RUN_LOG_TABLE):
        write_table(spark.createDataFrame([], RUN_LOG_SCHEMA), 'bronze', RUN_LOG_TABLE, 'overwrite')
        logger.info('Created %s', RUN_LOG_TABLE)
except Exception as exc:
    logger.error('Creating control tables failed: %s', exc)
    raise

display(read_table('bronze', CONFIG_TABLE))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: add the _batch_id audit column to bronze, so every row says which batch it came from.
for table in EXISTING_BRONZE:                                                   # new tables get it on first load
    try:
        if '_batch_id' not in read_table('bronze', table).columns:                # add it only once
            spark.sql(f"ALTER TABLE delta.`{table_path('bronze', table)}` ADD COLUMNS (_batch_id STRING)")
            logger.info('bronze.%s: added _batch_id (Session 1 rows stay null = initial load)', table)
        else:
            logger.info('bronze.%s: _batch_id already present', table)
    except Exception as exc:
        logger.error('bronze.%s: could not add _batch_id: %s', table, exc)
        raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: starting watermarks. Session 1 data counts as already processed, so nothing is loaded twice.
SETUP_RUN_ID = resolve_run_id('setup')

for table in EXISTING_BRONZE:                                                   # new tables set their own on first load
    try:
        if get_watermark(table, 'bronze') is None:                                # bronze: last batch folder read
            set_watermark(table, 'bronze', INITIAL_BATCH_ID, SETUP_RUN_ID)
        if get_watermark(table, 'silver') is None:                                # silver: last _ingested_at merged
            latest = (read_table('bronze', table)
                      .agg(F.date_format(F.max('_ingested_at'), WATERMARK_TS_FORMAT).alias('wm'))
                      .first()['wm'])
            set_watermark(table, 'silver', latest, SETUP_RUN_ID)
    except Exception as exc:
        logger.error('%s: could not set starting watermarks: %s', table, exc)
        raise

display(read_table('bronze', WATERMARK_TABLE).orderBy('table_name', 'layer'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: turn on the change data feed (CDF) for every silver table.
for table in EXISTING_SILVER:                                                   # new tables get CDF on first load
    try:
        if not cdf_enabled('silver', table):
            enable_cdf('silver', table)
        logger.info('silver.%s: change data feed ON', table)
    except Exception as exc:
        logger.error('silver.%s: could not enable CDF: %s', table, exc)
        raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: check everything in one table.
summary = [(t,
            read_table('bronze', t).count() if t in EXISTING_BRONZE else None,
            read_table('silver', t).count() if t in EXISTING_SILVER else None,
            '_batch_id' in read_table('bronze', t).columns if t in EXISTING_BRONZE else None,
            cdf_enabled('silver', t) if t in EXISTING_SILVER else None,
            get_watermark(t, 'bronze'),
            get_watermark(t, 'silver')) for t in DATA_TABLES]
display(spark.createDataFrame(summary, 'table string, bronze_rows long, silver_rows long, bronze_has_batch_id boolean, silver_cdf_on boolean, bronze_watermark string, silver_watermark string'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
