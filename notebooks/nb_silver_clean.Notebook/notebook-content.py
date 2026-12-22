# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_silver_clean (Session 2): clean only what is new, then MERGE
# **What changed since Session 1**
# - The cleaning rules are the **same**; each table's rules are now a small function.
# - **Incremental** (default): read only bronze rows newer than the silver watermark, keep the newest row per key, then **MERGE**: new keys are inserted, changed keys are updated, unchanged rows are left alone.
# - **Full**: rebuild silver from all of bronze (newest row per key) and overwrite, the Session 1 behaviour.
# - Rejects are kept up to date: new rejects are upserted, rows that are now valid leave the reject table.
# - Silver tables have the **change data feed** on, so every insert and update is recorded (see nb_cdf_explore).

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

# Cell 1: the Session 1 helper functions, unchanged.
RUN_ID = resolve_run_id(run_id)
AUDIT_COLUMNS = ['_ingested_at', '_batch_id']    # carried through cleaning to pick the newest row per key


def parse_date(col_name):
    """Turn text like 2025-03-15 OR 15/03/2025 into a real date. Anything else becomes null."""
    c = F.trim(F.col(col_name))
    return (F.when(c.rlike(r'^\d{4}-\d{2}-\d{2}$'), F.to_date(c, 'yyyy-MM-dd'))
             .when(c.rlike(r'^\d{2}/\d{2}/\d{4}$'), F.to_date(c, 'dd/MM/yyyy')))


def standardize(col_name, mapping, default='Unknown'):
    """Map many spellings to one clean value, e.g. 'PROF' and 'professional ' -> 'Professional'."""
    key = F.lower(F.trim(F.col(col_name)))
    expr = None
    for raw_value, clean_value in mapping.items():
        expr = F.when(key == raw_value, clean_value) if expr is None else expr.when(key == raw_value, clean_value)
    return expr.otherwise(default)


def to_number(col_name):
    """Text -> decimal number; bad text becomes null instead of crashing."""
    return F.expr(f'try_cast(trim({col_name}) AS DOUBLE)')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: the cleaning rules per table, the same rules as Session 1 Cells 2 to 5.
def clean_members(raw):
    """Names, valid emails, real dates, four membership types, Active or Lapsed."""
    email = F.lower(F.trim(F.col('email')))
    return raw.select(
        F.upper(F.trim('member_id')).alias('member_id'),
        F.initcap(F.trim('first_name')).alias('first_name'),
        F.initcap(F.trim('last_name')).alias('last_name'),
        F.when(email.rlike(r'^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$'), email).alias('email'),   # invalid -> null
        F.initcap(F.trim('city')).alias('city'),
        parse_date('join_date').alias('join_date'),
        standardize('membership_type', {'student': 'Student', 'professional': 'Professional', 'prof': 'Professional',
                                        'corporate': 'Corporate', 'retired': 'Retired'}).alias('membership_type'),
        standardize('status', {'active': 'Active', 'lapsed': 'Lapsed'}).alias('member_status'),
        *AUDIT_COLUMNS)


def clean_events(raw):
    """Event types in Title Case, real dates, numeric prices."""
    return raw.select(
        F.upper(F.trim('event_id')).alias('event_id'),
        F.trim('event_name').alias('event_name'),
        F.initcap(F.trim('event_type')).alias('event_type'),
        parse_date('event_date').alias('event_date'),
        F.trim('location').alias('location'),
        to_number('member_price').alias('member_price'),
        *AUDIT_COLUMNS)


def clean_registrations(raw):
    """Standard status words, real dates, numeric amounts."""
    return raw.select(
        F.trim('registration_id').alias('registration_id'),
        F.upper(F.trim('member_id')).alias('member_id'),
        F.upper(F.trim('event_id')).alias('event_id'),
        parse_date('registration_date').alias('registration_date'),
        standardize('status', {'registered': 'Registered', 'attended': 'Attended', 'no show': 'No Show',
                               'no-show': 'No Show', 'cancelled': 'Cancelled', 'canceled': 'Cancelled'}).alias('status'),
        to_number('amount_paid').alias('amount_paid'),
        *AUDIT_COLUMNS)


def clean_dues_payments(raw):
    """Standard payment type and method, real dates, numeric amounts."""
    return raw.select(
        F.trim('payment_id').alias('payment_id'),
        F.upper(F.trim('member_id')).alias('member_id'),
        parse_date('payment_date').alias('payment_date'),
        standardize('payment_type', {'new join': 'New Join', 'renewal': 'Renewal'}).alias('payment_type'),
        to_number('amount').alias('amount'),
        standardize('payment_method', {'card': 'Card', 'credit card': 'Card', 'ach': 'ACH',
                                       'check': 'Check', 'cheque': 'Check'}).alias('payment_method'),
        *AUDIT_COLUMNS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: the quarantine rules (referential integrity), the same rules as Session 1 Cells 4 and 5.
def known(table, key, flag):
    """Keys that exist in a silver table right now, with a True flag column."""
    return read_table('silver', table).select(key, F.lit(True).alias(flag))


def check_registrations(regs):
    """Add reject_reason: missing or unknown member, unknown event, bad amount, bad date."""
    return (regs
        .join(known('members', 'member_id', '_member_ok'), 'member_id', 'left')
        .join(known('events', 'event_id', '_event_ok'), 'event_id', 'left')
        .withColumn('reject_reason',
            F.when(F.col('member_id').isNull(), 'missing_member')
             .when(F.col('_member_ok').isNull(), 'unknown_member')
             .when(F.col('_event_ok').isNull(), 'unknown_event')
             .when(F.col('amount_paid').isNull() | (F.col('amount_paid') < 0), 'invalid_amount')
             .when(F.col('registration_date').isNull(), 'invalid_date'))
        .drop('_member_ok', '_event_ok'))


def check_dues_payments(pays):
    """Add reject_reason: missing or unknown member, bad amount, bad date."""
    return (pays
        .join(known('members', 'member_id', '_member_ok'), 'member_id', 'left')
        .withColumn('reject_reason',
            F.when(F.col('member_id').isNull(), 'missing_member')
             .when(F.col('_member_ok').isNull(), 'unknown_member')
             .when(F.col('amount').isNull() | (F.col('amount') <= 0), 'invalid_amount')
             .when(F.col('payment_date').isNull(), 'invalid_date'))
        .drop('_member_ok'))


# The metadata in etl_config says WHICH tables to load; these maps say HOW each one is cleaned and checked.
CLEANERS = {'members': clean_members, 'events': clean_events,
            'registrations': clean_registrations, 'dues_payments': clean_dues_payments}
CHECKS = {'registrations': check_registrations, 'dues_payments': check_dues_payments}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: process one table: read new rows, clean, keep newest per key, check, then MERGE or overwrite.
def save_rejects(rejected, table, key, valid, load_type):
    """Keep <table>_rejected current: overwrite (full) or upsert new rejects and clear fixed ones (incremental)."""
    reject_table = f'{table}_rejected'
    if load_type == 'full' or not table_exists('silver', reject_table):
        write_table(rejected, 'silver', reject_table, 'overwrite')
        return
    merge_upsert(rejected, 'silver', reject_table, key, only_when_changed=False)
    delete_matching_keys(valid, 'silver', reject_table, key)                  # fixed rows leave the quarantine


def process_table(config_row, load_type):
    """Clean one table and load it into silver. Returns nothing; results go to etl_run_log."""
    table, key, started = config_row['table_name'], config_row['business_key'], now_utc()
    if table not in CLEANERS:                                                 # metadata without rules: stop clearly
        raise ValueError(f"No cleaning rules for '{table}'. Add a clean_{table} function to CLEANERS.")
    if load_type == 'incremental' and not table_exists('silver', table):    # very first load: nothing to merge into
        logger.info('silver.%s does not exist yet: first load runs in full', table)
        load_type = 'full'
    raw = read_table('bronze', table)
    if '_batch_id' not in raw.columns:                                        # bronze not yet loaded by Session 2 code
        raw = raw.withColumn('_batch_id', F.lit(None).cast('string'))
    watermark = get_watermark(table, 'silver')
    if load_type == 'incremental':
        if not cdf_enabled('silver', table):                                  # record every change from now on
            enable_cdf('silver', table)
            logger.info('silver.%s: change data feed switched on', table)
        if watermark is None:                                                 # first incremental run after Session 1:
            watermark = (raw.filter(F.col('_batch_id').isNull() | (F.col('_batch_id') == INITIAL_BATCH_ID))
                         .agg(F.date_format(F.max('_ingested_at'), WATERMARK_TS_FORMAT)).first()[0])
            logger.info('silver.%s: Session 1 rows count as already loaded (up to %s)', table, watermark)
    if load_type == 'incremental' and watermark:
        raw = raw.filter(F.col('_ingested_at') > F.to_timestamp(F.lit(watermark)))   # only rows we have not seen
    rows_read = raw.count()
    if rows_read == 0:
        log_run(RUN_ID, 'silver', table, load_type, 'skipped', started, watermark_from=watermark,
                watermark_to=watermark, message='no new bronze rows')
        return
    new_watermark = raw.agg(F.date_format(F.max('_ingested_at'), WATERMARK_TS_FORMAT)).first()[0]

    newest = latest_per_key(CLEANERS[table](raw), key, ['_batch_id', '_ingested_at'])   # one row per key
    checked = CHECKS[table](newest) if table in CHECKS else newest.withColumn('reject_reason', F.lit(None).cast('string'))
    checked = checked.withColumn('_silver_loaded_at', F.current_timestamp()).drop(*AUDIT_COLUMNS).cache()
    valid = checked.filter(F.col('reject_reason').isNull()).drop('reject_reason')
    rejected = checked.filter(F.col('reject_reason').isNotNull())
    rows_valid, rows_rejected = valid.count(), rejected.count()

    if load_type == 'full':
        write_table(valid, 'silver', table, 'overwrite')                      # Session 1 behaviour
        enable_cdf('silver', table)                                           # keep CDF on after a rebuild
        inserted, updated = rows_valid, 0
    else:
        inserted, updated = merge_upsert(valid, 'silver', table, key)         # insert new keys, update changed
    if table in CHECKS:
        save_rejects(rejected, table, key, valid, load_type)
    checked.unpersist()

    set_watermark(table, 'silver', new_watermark, RUN_ID)                     # only after the writes succeeded
    log_run(RUN_ID, 'silver', table, load_type, 'succeeded', started, rows_read=rows_read,
            rows_duplicate=rows_read - rows_valid - rows_rejected, rows_inserted=inserted, rows_updated=updated,
            rows_rejected=rows_rejected, watermark_from=watermark, watermark_to=new_watermark,
            message=f'{rows_valid - inserted - updated} unchanged')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: run every active table in load order (members and events before registrations and dues).
failures = []
for config_row in read_config():
    load_type = resolve_load_type(config_row, load_mode)
    try:
        process_table(config_row, load_type)
    except Exception as exc:
        failures.append(config_row['table_name'])
        log_run(RUN_ID, 'silver', config_row['table_name'], load_type, 'failed', now_utc(), message=str(exc))

show_run_log(RUN_ID)
raise_if_failures(failures)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: data quality for this run. Every row read is accounted for: duplicate, inserted, updated, unchanged or rejected.
display(read_table('bronze', RUN_LOG_TABLE)
        .filter((F.col('run_id') == RUN_ID) & (F.col('layer') == 'silver'))
        .withColumn('rows_unchanged', F.col('rows_read') - F.col('rows_duplicate') - F.col('rows_inserted')
                    - F.col('rows_updated') - F.col('rows_rejected'))
        .select('table_name', 'load_type', 'status', 'rows_read', 'rows_duplicate', 'rows_inserted',
                'rows_updated', 'rows_unchanged', 'rows_rejected'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 7: why were rows rejected? (unchanged from Session 1)
display(read_table('silver', 'registrations_rejected').groupBy('reject_reason').count().orderBy(F.desc('count')))
display(read_table('silver', 'dues_payments_rejected').groupBy('reject_reason').count().orderBy(F.desc('count')))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
