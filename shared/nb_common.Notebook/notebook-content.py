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
# | Section | What it gives you |
# |---|---|
# | Logger | `logger.info(...)`, one consistent format in every notebook |
# | Settings | Lakehouse names and folders from the variable library `vl_riverbend` (no hardcoded values) |
# | Paths and tables | `read_table`, `write_table`, `table_exists` for any layer, by OneLake path |
# | Metadata | `read_config` (what to load), `get_watermark` / `set_watermark` (where we left off) |
# | Run log | `log_run` writes one audit row per table per run into `etl_run_log` |
# | Delta helpers | `merge_upsert`, `delete_matching_keys`, `latest_per_key`, `enable_cdf` |
# | Control tables | Created automatically the first time this runs (`etl_config` is seeded with the four tables) |

# CELL ********************

# Cell 1: imports and the shared logger.
import logging
import re
import sys
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, functions as F, types as T
from pyspark.sql.window import Window


def get_logger(name='riverbend', level=logging.INFO):
    """Return one shared logger that prints to the notebook output."""
    log = logging.getLogger(name)                       # same name always returns the same logger
    if not log.handlers:                                # add the handler only once, even if %run twice
        handler = logging.StreamHandler(sys.stdout)     # notebook output shows stdout
        handler.setFormatter(logging.Formatter('%(asctime)s | %(levelname)-7s | %(message)s', '%H:%M:%S'))
        log.addHandler(handler)
    log.setLevel(level)                                 # INFO and above are shown
    log.propagate = False                               # stop duplicate lines from the root logger
    return log


logger = get_logger()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: settings. Environment values come from the variable library, never from code.
VARIABLE_LIBRARY = 'vl_riverbend'    # the one name we must know up front: where the settings live

# Used ONLY when the variable library is missing, so the workshop still runs. Same keys as the library.
FALLBACK_SETTINGS = {
    'bronze_lakehouse': 'lh_bronze',
    'silver_lakehouse': 'lh_silver',
    'gold_lakehouse': 'lh_gold',
    'landing_folder': 'Files/landing',
    'incremental_folder': 'Files/landing/incremental',
    'table_schema': 'dbo',
}

# Fixed design names (the same in every environment), kept in one place.
CONFIG_TABLE = 'etl_config'          # what to load: one row per table
WATERMARK_TABLE = 'etl_watermark'    # where each table left off, per layer
RUN_LOG_TABLE = 'etl_run_log'        # one audit row per table per run
INITIAL_BATCH_ID = '0000-initial'    # batch id of the Session 1 files; sorts before any date folder
LOAD_TYPES = ('full', 'incremental')
LOAD_MODES = ('config',) + LOAD_TYPES   # 'config' = use each table's load_type from etl_config
WATERMARK_TS_FORMAT = 'yyyy-MM-dd HH:mm:ss.SSSSSS'
BATCH_FOLDER_PATTERN = re.compile(r'^\d{4}-\d{2}-\d{2}$')    # batch folders are named YYYY-MM-DD
SAFE_NAME_PATTERN = re.compile(r'^[a-z][a-z0-9_]*$')         # table and column names we accept


def load_settings():
    """Read environment settings from the variable library, falling back to defaults if it is missing."""
    settings = dict(FALLBACK_SETTINGS)                                   # start from the fallback values
    try:
        library = notebookutils.variableLibrary.getLibrary(VARIABLE_LIBRARY)   # open vl_riverbend
        for key in settings:                                             # take every key the library defines
            value = getattr(library, key, None)
            if value not in (None, ''):
                settings[key] = str(value)
        logger.info('Settings loaded from variable library %s', VARIABLE_LIBRARY)
    except Exception as exc:                                             # library missing or not enabled
        logger.warning('Variable library %s not available (%s). Using fallback settings.', VARIABLE_LIBRARY, exc)
    return settings


SETTINGS = load_settings()
WORKSPACE = notebookutils.runtime.context['currentWorkspaceName']      # read from the runtime, not typed in
LAYER_LAKEHOUSE = {'bronze': SETTINGS['bronze_lakehouse'],
                   'silver': SETTINGS['silver_lakehouse'],
                   'gold': SETTINGS['gold_lakehouse']}
logger.info('Workspace %s | lakehouses %s', WORKSPACE, LAYER_LAKEHOUSE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: paths, reading and writing tables in any layer.
def lakehouse_root(layer):
    """OneLake root of the lakehouse that holds a layer (bronze, silver or gold)."""
    if layer not in LAYER_LAKEHOUSE:                                     # reject typos early
        raise ValueError(f"Unknown layer '{layer}'. Use one of {list(LAYER_LAKEHOUSE)}.")
    return f'abfss://{WORKSPACE}@onelake.dfs.fabric.microsoft.com/{LAYER_LAKEHOUSE[layer]}.Lakehouse'


def table_path(layer, table):
    """OneLake path of a Delta table, for example .../lh_silver.Lakehouse/Tables/dbo/members."""
    if not SAFE_NAME_PATTERN.match(table):                               # only simple snake_case names
        raise ValueError(f"Invalid table name '{table}'.")
    return f"{lakehouse_root(layer)}/Tables/{SETTINGS['table_schema']}/{table}"


def files_path(relative_path):
    """OneLake path of a file or folder under the bronze lakehouse, for example Files/landing."""
    return f"{lakehouse_root('bronze')}/{relative_path.strip('/')}"


def table_exists(layer, table):
    """True if the Delta table exists in that layer."""
    return DeltaTable.isDeltaTable(spark, table_path(layer, table))


def read_table(layer, table):
    """Read a Delta table from any layer by its OneLake path."""
    try:
        return spark.read.format('delta').load(table_path(layer, table))
    except Exception as exc:
        logger.error('Could not read %s.%s: %s', layer, table, exc)
        raise


def write_table(df, layer, table, mode='overwrite'):
    """Write a DataFrame as a Delta table. overwrite = rebuild, append = add rows (new columns allowed)."""
    if mode not in ('overwrite', 'append'):
        raise ValueError(f"mode must be 'overwrite' or 'append', not '{mode}'.")
    try:
        writer = df.write.format('delta').mode(mode)
        writer = writer.option('overwriteSchema', 'true') if mode == 'overwrite' else writer.option('mergeSchema', 'true')
        writer.save(table_path(layer, table))                            # the lakehouse registers it as a table
    except Exception as exc:
        logger.error('Could not write %s.%s (%s): %s', layer, table, mode, exc)
        raise


def path_exists(path):
    """True if a file or folder exists in OneLake."""
    try:
        return notebookutils.fs.exists(path)
    except Exception as exc:                                             # treat lookup errors as "not there"
        logger.warning('Could not check %s: %s', path, exc)
        return False


def require_tables(layer, tables):
    """Stop with a friendly message if tables that should exist are missing."""
    missing = [t for t in tables if not table_exists(layer, t)]
    if missing:
        raise RuntimeError(f'Missing {layer} tables {missing}. Complete Session 1 first.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: metadata. etl_config says WHAT to load; etl_watermark says WHERE each table left off.
def now_utc():
    """Current UTC time without a time zone, matching Spark timestamps in Fabric."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def resolve_run_id(run_id):
    """Pipeline runs pass their RunId; manual runs get a readable unique id."""
    run_id = (run_id or '').strip()
    return run_id if run_id and run_id != 'manual' else f"manual-{now_utc():%Y%m%d-%H%M%S}"


def validate_config_row(row):
    """Check one etl_config row before it drives any code."""
    if not SAFE_NAME_PATTERN.match(row['table_name'] or ''):
        raise ValueError(f"etl_config: invalid table_name '{row['table_name']}'.")
    if not SAFE_NAME_PATTERN.match(row['business_key'] or ''):
        raise ValueError(f"etl_config: invalid business_key '{row['business_key']}' for {row['table_name']}.")
    if row['load_type'] not in LOAD_TYPES:
        raise ValueError(f"etl_config: load_type for {row['table_name']} must be one of {LOAD_TYPES}.")
    if not (row['source_file'] or '').endswith('.csv'):
        raise ValueError(f"etl_config: source_file for {row['table_name']} must be a .csv file.")
    return row


def read_config():
    """Active etl_config rows, in load order (dimensions before facts)."""
    rows = (read_table('bronze', CONFIG_TABLE)
            .filter(F.col('is_active'))                                   # paused tables are skipped
            .orderBy('load_order', 'table_name')
            .collect())
    configs = [validate_config_row(r.asDict()) for r in rows]
    logger.info('etl_config: %d active tables -> %s', len(configs), [c['table_name'] for c in configs])
    return configs


def resolve_load_type(config_row, load_mode):
    """'config' uses the table's own load_type; 'full' or 'incremental' overrides it for this run."""
    if load_mode not in LOAD_MODES:
        raise ValueError(f"load_mode must be one of {LOAD_MODES}, not '{load_mode}'.")
    return config_row['load_type'] if load_mode == 'config' else load_mode


def get_watermark(table, layer):
    """Last value processed for a table in a layer, or None on the very first run."""
    rows = (read_table('bronze', WATERMARK_TABLE)
            .filter((F.col('table_name') == table) & (F.col('layer') == layer))
            .select('watermark_value')
            .collect())
    return rows[0]['watermark_value'] if rows else None


def set_watermark(table, layer, value, run_id):
    """Upsert the watermark. Call this only AFTER the data write succeeded."""
    source = (spark.createDataFrame([(table, layer, value, run_id)],
                                    'table_name string, layer string, watermark_value string, run_id string')
              .withColumn('updated_at', F.current_timestamp()))
    target = DeltaTable.forPath(spark, table_path('bronze', WATERMARK_TABLE))
    (target.alias('t')
        .merge(source.alias('s'), 't.table_name = s.table_name AND t.layer = s.layer')
        .whenMatchedUpdateAll()                                           # move the existing bookmark
        .whenNotMatchedInsertAll()                                        # or create it the first time
        .execute())
    logger.info('Watermark %s.%s -> %s', layer, table, value)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: the run log, one audit row per table per run.
RUN_LOG_SCHEMA = T.StructType([
    T.StructField('run_id', T.StringType()),
    T.StructField('notebook', T.StringType()),
    T.StructField('layer', T.StringType()),
    T.StructField('table_name', T.StringType()),
    T.StructField('load_type', T.StringType()),
    T.StructField('status', T.StringType()),                 # succeeded | skipped | failed
    T.StructField('rows_read', T.LongType()),
    T.StructField('rows_duplicate', T.LongType()),
    T.StructField('rows_inserted', T.LongType()),
    T.StructField('rows_updated', T.LongType()),
    T.StructField('rows_rejected', T.LongType()),
    T.StructField('watermark_from', T.StringType()),
    T.StructField('watermark_to', T.StringType()),
    T.StructField('message', T.StringType()),
    T.StructField('started_at', T.TimestampType()),
    T.StructField('finished_at', T.TimestampType()),
])


def current_notebook():
    """Name of the notebook that is running (for the run log)."""
    return notebookutils.runtime.context.get('currentNotebookName') or 'unknown'


def log_run(run_id, layer, table_name, load_type, status, started_at, rows_read=0, rows_duplicate=0,
            rows_inserted=0, rows_updated=0, rows_rejected=0, watermark_from=None, watermark_to=None, message=''):
    """Append one row to etl_run_log. A logging failure is reported but never hides the real result."""
    row = (run_id, current_notebook(), layer, table_name, load_type, status, int(rows_read), int(rows_duplicate),
           int(rows_inserted), int(rows_updated), int(rows_rejected), watermark_from, watermark_to,
           (message or '')[:1000], started_at, now_utc())
    try:
        write_table(spark.createDataFrame([row], RUN_LOG_SCHEMA), 'bronze', RUN_LOG_TABLE, mode='append')
    except Exception as exc:
        logger.error('Could not write run log for %s.%s: %s', layer, table_name, exc)
    level = logging.ERROR if status == 'failed' else logging.INFO
    logger.log(level, '%-6s %-24s %-11s %-9s read=%s dup=%s ins=%s upd=%s rej=%s %s', layer, table_name,
               load_type, status, rows_read, rows_duplicate, rows_inserted, rows_updated, rows_rejected, message)


def show_run_log(run_id):
    """Display this run's rows from etl_run_log."""
    display(read_table('bronze', RUN_LOG_TABLE).filter(F.col('run_id') == run_id).orderBy('started_at'))


def raise_if_failures(failures):
    """Fail the notebook (and so the pipeline) if any table failed, after the others had their chance."""
    if failures:
        raise RuntimeError(f'{len(failures)} table(s) failed: {failures}. See etl_run_log and the output above.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: Delta helpers used by the incremental loads.
def latest_per_key(df, key, order_columns):
    """Keep one row per key: the newest one by the given columns (newest batch first)."""
    window = Window.partitionBy(key).orderBy(*[F.col(c).desc_nulls_last() for c in order_columns])
    return df.withColumn('_rn', F.row_number().over(window)).filter(F.col('_rn') == 1).drop('_rn')


def merge_upsert(source_df, layer, table, key, only_when_changed=True):
    """MERGE on the business key: insert new keys, update existing keys. Returns (inserted, updated).

    With only_when_changed, a row is updated only if a business column really changed, so re-running
    a batch writes nothing and the change data feed shows only real changes. Audit columns (_*) are ignored.
    """
    target = DeltaTable.forPath(spark, table_path(layer, table))
    compare = [c for c in source_df.columns if c != key and not c.startswith('_')]
    changed = ' OR '.join(f'NOT (t.`{c}` <=> s.`{c}`)' for c in compare) if only_when_changed and compare else None
    (target.alias('t')
        .merge(source_df.alias('s'), f't.`{key}` = s.`{key}`')        # match on the business key
        .whenMatchedUpdateAll(condition=changed)                        # key exists -> update (if changed)
        .whenNotMatchedInsertAll()                                      # key is new -> insert
        .execute())
    metrics = target.history(1).select('operationMetrics').first()['operationMetrics'] or {}
    return int(metrics.get('numTargetRowsInserted', 0)), int(metrics.get('numTargetRowsUpdated', 0))


def delete_matching_keys(keys_df, layer, table, key):
    """Delete rows whose key appears in keys_df (used to clear rejects that are now fixed)."""
    target = DeltaTable.forPath(spark, table_path(layer, table))
    target.alias('t').merge(keys_df.select(key).distinct().alias('s'), f't.`{key}` = s.`{key}`').whenMatchedDelete().execute()


def enable_cdf(layer, table):
    """Switch on the Delta change data feed: from now on every change to the table is recorded."""
    spark.sql(f"ALTER TABLE delta.`{table_path(layer, table)}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")


def cdf_enabled(layer, table):
    """True if the change data feed is on for the table."""
    properties = DeltaTable.forPath(spark, table_path(layer, table)).detail().first()['properties'] or {}
    return properties.get('delta.enableChangeDataFeed', 'false').lower() == 'true'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 7: create the control tables the first time (nothing happens once they exist).
CONFIG_COLUMNS = ('table_name string, source_file string, business_key string, load_type string, '
                  'load_order int, is_active boolean, description string')
CONFIG_SEED = [    # the starting rows; afterwards you edit the etl_config TABLE, not this list
    ('members',       'members.csv',       'member_id',       'incremental', 1, True, 'One row per member'),
    ('events',        'events.csv',        'event_id',        'incremental', 1, True, 'One row per event'),
    ('registrations', 'registrations.csv', 'registration_id', 'incremental', 2, True, 'Who signed up for which event'),
    ('dues_payments', 'dues_payments.csv', 'payment_id',      'incremental', 2, True, 'Annual dues paid by members'),
]
WATERMARK_COLUMNS = 'table_name string, layer string, watermark_value string, updated_at timestamp, run_id string'


def ensure_control_tables():
    """Create etl_config (seeded), etl_watermark and etl_run_log in the bronze lakehouse if they are missing."""
    wanted = [(CONFIG_TABLE, lambda: spark.createDataFrame(CONFIG_SEED, CONFIG_COLUMNS)),
              (WATERMARK_TABLE, lambda: spark.createDataFrame([], WATERMARK_COLUMNS)),
              (RUN_LOG_TABLE, lambda: spark.createDataFrame([], RUN_LOG_SCHEMA))]
    for table, build in wanted:
        try:
            if not table_exists('bronze', table):
                write_table(build(), 'bronze', table, 'overwrite')
                logger.info('Created control table %s', table)
        except Exception as exc:
            logger.error('Could not create control table %s: %s', table, exc)
            raise


ensure_control_tables()
logger.info('nb_common loaded')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
