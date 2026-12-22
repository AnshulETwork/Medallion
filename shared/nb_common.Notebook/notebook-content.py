# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_common: shared settings and helpers
# Every Riverbend notebook loads this one with `%run nb_common`. Do not schedule it on its own.
# 
# | Cell | What it gives you |
# |---|---|
# | 1 | `logger`: one log format in every notebook |
# | 2 | `SETTINGS`: lakehouse names and folders from the variable library `vl_riverbend` |
# | 3 | `read_table`, `write_table`, `table_exists`: any layer, by OneLake path |
# | 4 | `read_config` (what to load), `get_watermark` / `set_watermark` (where we left off) |
# | 5 | `log_run` (one audit row per table) and `run_all_tables` (the loop bronze and silver share) |
# | 6 | `latest_per_key`, `merge_upsert`, `enable_cdf` |
# | 7 | Creates the `etl_` control tables the first time it runs |

# CELL ********************

# Cell 1: imports and one shared logger.
import logging                                                            # logging: the shared logger below
import re                                                                 # re: regular expressions, to check folder names
import sys                                                                # sys: send log lines to the notebook output
from datetime import datetime                                             # datetime: the current time, for manual run ids

from delta.tables import DeltaTable                   # Delta helpers: MERGE, history, isDeltaTable
from pyspark.sql import functions as F                # column functions: F.col, F.lit, F.max ...
from pyspark.sql.window import Window                 # used to keep the newest row per key

logger = logging.getLogger('riverbend')               # same name = same logger in every notebook
if not logger.handlers:                               # add the handler once, even if %run runs twice
    handler = logging.StreamHandler(sys.stdout)       # print log lines into the notebook output
    handler.setFormatter(logging.Formatter('%(asctime)s | %(levelname)s | %(message)s', '%H:%M:%S'))  # format: time | level | message
    logger.addHandler(handler)                                            # attach the format to the logger
logger.setLevel(logging.INFO)                         # show INFO, WARNING and ERROR
logger.propagate = False                              # stop the same line printing twice

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: settings. Environment values come from the variable library, never from code.
VARIABLE_LIBRARY = 'vl_riverbend'                     # the only name we must know: where the settings live
FALLBACK_SETTINGS = {                                 # used ONLY if the variable library is missing
    'bronze_lakehouse': 'lh_bronze',
    'silver_lakehouse': 'lh_silver',
    'gold_lakehouse': 'lh_gold',
    'landing_folder': 'Files/landing',                                    # where the Session 1 files are
    'incremental_folder': 'Files/landing/incremental',                    # where the daily batch folders arrive
    'table_schema': 'dbo',                                                # lakehouse schema of every table
}
ONELAKE_HOST = 'onelake.dfs.fabric.microsoft.com'     # the OneLake endpoint, the same for every workspace
CONFIG_TABLE = 'etl_config'                           # control table: which tables to load, and how
WATERMARK_TABLE = 'etl_watermark'                     # control table: last batch loaded per table and layer
RUN_LOG_TABLE = 'etl_run_log'                         # control table: one row per table per run
INITIAL_BATCH = '0000-initial'                        # batch name of the Session 1 files (sorts before any date)
BATCH_FOLDER_PATTERN = re.compile(r'^\d{4}-\d{2}-\d{2}$')   # batch folders are named YYYY-MM-DD
LOAD_MODES = ('config', 'full', 'incremental')        # config = use each table's own load_type


def load_settings():
    """Read the settings from the variable library; use the fallback values if it is missing."""
    settings = dict(FALLBACK_SETTINGS)                                     # start from the defaults
    try:
        library = notebookutils.variableLibrary.getLibrary(VARIABLE_LIBRARY)   # open vl_riverbend
        settings.update({key: getattr(library, key) for key in settings})  # take every value from the library
        logger.info('Settings loaded from variable library %s', VARIABLE_LIBRARY)
    except Exception as exc:                                               # library missing: keep the defaults
        logger.warning('Variable library %s not available (%s): using fallback settings', VARIABLE_LIBRARY, exc)
    return settings


SETTINGS = load_settings()                                                # e.g. SETTINGS['silver_lakehouse']
WORKSPACE = notebookutils.runtime.context['currentWorkspaceName']         # this workspace, read at run time
logger.info('Workspace %s, settings %s', WORKSPACE, SETTINGS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: paths, and reading / writing Delta tables in any layer.
def lakehouse_root(layer):
    """OneLake root of a layer's lakehouse, e.g. silver -> abfss://<workspace>@onelake.../lh_silver.Lakehouse."""
    lakehouse = SETTINGS[f'{layer}_lakehouse']                            # bronze/silver/gold -> lakehouse name
    return f'abfss://{WORKSPACE}@{ONELAKE_HOST}/{lakehouse}.Lakehouse'


def table_path(layer, table):
    """OneLake path of a table, e.g. .../lh_silver.Lakehouse/Tables/dbo/members."""
    return f"{lakehouse_root(layer)}/Tables/{SETTINGS['table_schema']}/{table}"


def files_path(relative_path):
    """OneLake path of a file or folder in the bronze lakehouse, e.g. Files/landing."""
    return f'{lakehouse_root("bronze")}/{relative_path}'


def table_exists(layer, table):
    """True if the Delta table exists."""
    return DeltaTable.isDeltaTable(spark, table_path(layer, table))


def read_table(layer, table):
    """Read a Delta table as a DataFrame."""
    return spark.read.format('delta').load(table_path(layer, table))


def write_table(df, layer, table, mode='overwrite'):
    """Save a DataFrame as a Delta table. overwrite = rebuild it, append = add the rows."""
    schema_option = 'overwriteSchema' if mode == 'overwrite' else 'mergeSchema'   # allow new columns either way
    df.write.format('delta').mode(mode).option(schema_option, 'true').save(table_path(layer, table))  # write the Delta files into the table's OneLake folder


def path_exists(path):
    """True if a file or folder exists in OneLake."""
    try:
        return notebookutils.fs.exists(path)
    except Exception as exc:                                               # lookup failed: treat as missing
        logger.warning('Could not check %s: %s', path, exc)
        return False


def require_tables(layer, tables):
    """Stop with a clear message if tables that should exist are missing."""
    missing = [t for t in tables if not table_exists(layer, t)]            # tables that are not there
    if missing:                                                           # at least one table is missing
        raise RuntimeError(f'Missing {layer} tables {missing}. Run the pipeline first.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: metadata. etl_config says WHAT to load; etl_watermark says WHERE each table left off.
def resolve_run_id(run_id):
    """Pipeline runs pass their RunId; a manual run gets manual-<date-time>."""
    return run_id if run_id != 'manual' else f'manual-{datetime.now():%Y%m%d-%H%M%S}'


def read_config():
    """The active rows of etl_config, dimensions first (load_order 1), then facts (2)."""
    rows = read_table('bronze', CONFIG_TABLE).filter('is_active').orderBy('load_order', 'table_name').collect()  # active rows only, sorted, brought into Python as a list
    logger.info('etl_config: %s', [r.table_name for r in rows])           # which tables this run will load
    return rows


def resolve_load_type(config_row, load_mode):
    """The pipeline's load_mode wins; 'config' means use the table's own load_type."""
    if load_mode not in LOAD_MODES:                                        # catch a typo in the pipeline parameter
        raise ValueError(f"load_mode must be one of {LOAD_MODES}, not '{load_mode}'")
    load_type = config_row.load_type if load_mode == 'config' else load_mode  # config -> the table's own type, else the override
    if load_type not in ('full', 'incremental'):                          # catch a typo in etl_config
        raise ValueError(f"etl_config.load_type for {config_row.table_name} must be full or incremental")
    return load_type


def get_watermark(table, layer):
    """The last batch loaded for a table in a layer, or None if it was never loaded."""
    rows = (read_table('bronze', WATERMARK_TABLE)                         # read the watermark table ...
            .filter((F.col('table_name') == table) & (F.col('layer') == layer))   # this table, this layer
            .collect())                                                   # ... and bring the matching row (0 or 1) into Python
    return rows[0].watermark if rows else None


def set_watermark(table, layer, watermark):
    """Save the last batch loaded. Call it only AFTER the data was written."""
    new_row = spark.createDataFrame([(table, layer, watermark)], 'table_name string, layer string, watermark string')  # a one-row DataFrame with the new bookmark
    new_row = new_row.withColumn('updated_at', F.current_timestamp())     # when the bookmark moved
    (DeltaTable.forPath(spark, table_path('bronze', WATERMARK_TABLE)).alias('t')  # open etl_watermark for a MERGE
        .merge(new_row.alias('s'), 't.table_name = s.table_name AND t.layer = s.layer')   # same table and layer?
        .whenMatchedUpdateAll()                                            # yes: move the bookmark
        .whenNotMatchedInsertAll()                                         # no: create it
        .execute())                                                       # run the MERGE
    logger.info('Watermark %s.%s -> %s', layer, table, watermark)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: the run log, and the table loop that bronze and silver share.
RUN_LOG_COLUMNS = ('run_id string, layer string, table_name string, load_type string, status string, '  # columns of etl_run_log (logged_at is added on write)
                   'rows_read long, rows_inserted long, rows_updated long, rows_rejected long, message string')


def log_run(run_id, layer, table, load_type, status, read=0, inserted=0, updated=0, rejected=0, message=''):
    """Append one row to etl_run_log and print it."""
    row = [(run_id, layer, table, load_type, status, read, inserted, updated, rejected, message[:500])]  # one row; long messages are cut to 500 characters
    try:
        log_df = spark.createDataFrame(row, RUN_LOG_COLUMNS).withColumn('logged_at', F.current_timestamp())  # row -> DataFrame, plus the time it was logged
        write_table(log_df, 'bronze', RUN_LOG_TABLE, 'append')            # add the row to the log table
    except Exception as exc:                                               # a log failure must not hide the result
        logger.error('Could not write the run log for %s.%s: %s', layer, table, exc)
    level = logging.ERROR if status == 'failed' else logging.INFO      # failures stand out as ERROR
    logger.log(level, '%s.%s %s %s: read=%s inserted=%s updated=%s rejected=%s %s',  # also print the result in the notebook output
                layer, table, load_type, status, read, inserted, updated, rejected, message)


def run_all_tables(layer, run_id, load_mode, load_one):
    """Call load_one(config_row, load_type) for every active table. One failure does not stop the others."""
    failures = []                                                          # tables that failed in this run
    for config_row in read_config():                                       # tables in load order
        load_type = resolve_load_type(config_row, load_mode)               # full or incremental for this table
        try:
            load_one(config_row, load_type)                                # load the table
        except Exception as exc:                                           # log it and carry on with the next table
            failures.append(config_row.table_name)                        # remember the failure ...
            log_run(run_id, layer, config_row.table_name, load_type, 'failed', message=str(exc))  # ... and record it in etl_run_log
    display(read_table('bronze', RUN_LOG_TABLE).filter(F.col('run_id') == run_id))   # this run's log rows
    if failures:                                                           # fail the notebook, so the pipeline fails
        raise RuntimeError(f'{layer}: {failures} failed. See etl_run_log and the output above.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: Delta helpers for incremental loads.
def latest_per_key(df, key):
    """Keep one row per key: the one from the newest batch."""
    newest_first = Window.partitionBy(key).orderBy(F.col('_batch_id').desc(), F.col('_ingested_at').desc())  # per key, newest batch first
    return (df.withColumn('_rn', F.row_number().over(newest_first))       # 1 = newest row of each key
              .filter('_rn = 1')                                           # keep only that row
              .drop('_rn'))                                               # drop the helper column


def merge_upsert(df, layer, table, key):
    """MERGE on the business key: insert new keys, update keys whose values changed. Returns (inserted, updated)."""
    target = DeltaTable.forPath(spark, table_path(layer, table))          # open the table for a MERGE
    columns = [c for c in df.columns if c != key and not c.startswith('_')]   # business columns (skip _audit ones)
    changed = ' OR '.join(f'NOT (t.{c} <=> s.{c})' for c in columns)      # <=> is "equal", also when both are null
    (target.alias('t')                                                    # t = target (the table), s = source (the new rows)
        .merge(df.alias('s'), f't.{key} = s.{key}')                       # match old and new rows on the key
        .whenMatchedUpdateAll(condition=changed)                           # key exists and a value changed: update
        .whenNotMatchedInsertAll()                                         # key is new: insert
        .execute())                                                        # unchanged rows are not touched
    metrics = target.history(1).first()['operationMetrics']                # what that MERGE just did
    return int(metrics['numTargetRowsInserted']), int(metrics['numTargetRowsUpdated'])


def enable_cdf(layer, table):
    """Switch on the change data feed: from now on Delta records every row that changes."""
    spark.sql(f"ALTER TABLE delta.`{table_path(layer, table)}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")  # a table property: no data is rewritten

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 7: create the control tables the first time (does nothing once they exist).
CONFIG_COLUMNS = 'table_name string, source_file string, business_key string, load_type string, load_order int, is_active boolean'  # the columns of etl_config
CONFIG_SEED = [                                       # starting rows; afterwards edit the etl_config TABLE
    ('members',       'members.csv',       'member_id',       'incremental', 1, True),  # table, file, business key, load type, load order (1 = first), active
    ('events',        'events.csv',        'event_id',        'incremental', 1, True),
    ('registrations', 'registrations.csv', 'registration_id', 'incremental', 2, True),
    ('dues_payments', 'dues_payments.csv', 'payment_id',      'incremental', 2, True),
]
CONTROL_TABLES = {                                    # table name -> (rows, columns) to create it with
    CONFIG_TABLE: (CONFIG_SEED, CONFIG_COLUMNS),
    WATERMARK_TABLE: ([], 'table_name string, layer string, watermark string, updated_at timestamp'),
    RUN_LOG_TABLE: ([], RUN_LOG_COLUMNS + ', logged_at timestamp'),
}

try:
    for name, (rows, columns) in CONTROL_TABLES.items():                  # check each control table
        if not table_exists('bronze', name):                               # create only if missing
            write_table(spark.createDataFrame(rows, columns), 'bronze', name)  # save the rows with that schema as a new table
            logger.info('Created control table %s', name)
except Exception as exc:
    logger.error('Could not create the control tables: %s', exc)
    raise

logger.info('nb_common loaded')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
