# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1a47d78e-2667-499d-9ff9-775c43d3d89a",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "6fcf52f1-3dbf-4087-9a56-e60862c050dd",
# META       "known_lakehouses": [
# META         {
# META           "id": "1a47d78e-2667-499d-9ff9-775c43d3d89a"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_silver_clean (Session 2): clean only what is new, then MERGE
# **What changed since Session 1**
# - The cleaning rules are the **same**; each table's rules are now a small function.
# - **Incremental**: read only bronze batches newer than the watermark, keep the newest row per key, then **MERGE**:
#   new keys are inserted, changed keys are updated, unchanged rows are not touched.
# - **Full**: rebuild silver from all of bronze and overwrite (the Session 1 behaviour). The first run is always full.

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

# Cell 1: the Session 1 helper functions (same logic, now with a comment on every step).
RUN_ID = resolve_run_id(run_id)                                  # one id for every log row of this run
AUDIT_COLUMNS = ['_ingested_at', '_batch_id']                    # kept through cleaning to pick the newest row


def parse_date(col_name):
    """Turn text like 2025-03-15 OR 15/03/2025 into a real date. Anything else becomes null."""
    c = F.trim(F.col(col_name))                                  # remove spaces around the text
    return (F.when(c.rlike(r'^\d{4}-\d{2}-\d{2}$'), F.to_date(c, 'yyyy-MM-dd'))    # looks like 2025-03-15
             .when(c.rlike(r'^\d{2}/\d{2}/\d{4}$'), F.to_date(c, 'dd/MM/yyyy')))   # looks like 15/03/2025


def standardize(col_name, mapping, default='Unknown'):
    """Map many spellings to one clean value, e.g. 'PROF' and 'professional ' -> 'Professional'."""
    key = F.lower(F.trim(F.col(col_name)))                       # compare in lower case, without spaces
    expr = None                                                  # the when(...) chain is built below
    for raw_value, clean_value in mapping.items():               # one when(...) per known spelling
        expr = F.when(key == raw_value, clean_value) if expr is None else expr.when(key == raw_value, clean_value)
    return expr.otherwise(default)                               # any other spelling -> 'Unknown'


def to_number(col_name):
    """Text -> decimal number; bad text becomes null instead of crashing."""
    return F.expr(f'try_cast(trim({col_name}) AS DOUBLE)')       # try_cast gives null when it cannot convert

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: the cleaning rules per table, the same rules as Session 1 Cells 2 to 5.
# trim = remove spaces, upper/initcap = fix the case, alias = name of the clean column.
def clean_members(raw):
    """Names, valid emails, real dates, four membership types, Active or Lapsed."""
    email = F.lower(F.trim(F.col('email')))                      # emails compared in lower case
    return raw.select(
        F.upper(F.trim('member_id')).alias('member_id'),         # m00012 -> M00012
        F.initcap(F.trim('first_name')).alias('first_name'),     # PRIYA -> Priya
        F.initcap(F.trim('last_name')).alias('last_name'),                # SHARMA -> Sharma
        F.when(email.rlike(r'^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$'), email).alias('email'),   # invalid -> null
        F.initcap(F.trim('city')).alias('city'),                          # pune -> Pune
        parse_date('join_date').alias('join_date'),              # text -> real date
        standardize('membership_type', {'student': 'Student', 'professional': 'Professional', 'prof': 'Professional',  # many spellings -> one of four types
                                        'corporate': 'Corporate', 'retired': 'Retired'}).alias('membership_type'),
        standardize('status', {'active': 'Active', 'lapsed': 'Lapsed'}).alias('member_status'),  # source column status -> member_status
        *AUDIT_COLUMNS)                                          # keep _ingested_at and _batch_id


def clean_events(raw):
    """Event types in Title Case, real dates, numeric prices."""
    return raw.select(
        F.upper(F.trim('event_id')).alias('event_id'),                    # e012 -> E012
        F.trim('event_name').alias('event_name'),                         # remove spaces only
        F.initcap(F.trim('event_type')).alias('event_type'),     # workshop -> Workshop
        parse_date('event_date').alias('event_date'),                     # text -> real date
        F.trim('location').alias('location'),                             # remove spaces only
        to_number('member_price').alias('member_price'),         # text -> number
        *AUDIT_COLUMNS)


def clean_registrations(raw):
    """Standard status words, real dates, numeric amounts."""
    return raw.select(
        F.trim('registration_id').alias('registration_id'),               # remove spaces only
        F.upper(F.trim('member_id')).alias('member_id'),                  # m00012 -> M00012
        F.upper(F.trim('event_id')).alias('event_id'),                    # e012 -> E012
        parse_date('registration_date').alias('registration_date'),       # text -> real date
        standardize('status', {'registered': 'Registered', 'attended': 'Attended', 'no show': 'No Show',  # many spellings -> one status word
                               'no-show': 'No Show', 'cancelled': 'Cancelled', 'canceled': 'Cancelled'}).alias('status'),
        to_number('amount_paid').alias('amount_paid'),                    # text -> number
        *AUDIT_COLUMNS)


def clean_dues_payments(raw):
    """Standard payment type and method, real dates, numeric amounts."""
    return raw.select(
        F.trim('payment_id').alias('payment_id'),                         # remove spaces only
        F.upper(F.trim('member_id')).alias('member_id'),                  # m00012 -> M00012
        parse_date('payment_date').alias('payment_date'),                 # text -> real date
        standardize('payment_type', {'new join': 'New Join', 'renewal': 'Renewal'}).alias('payment_type'),  # new join -> New Join
        to_number('amount').alias('amount'),                              # text -> number
        standardize('payment_method', {'card': 'Card', 'credit card': 'Card', 'ach': 'ACH',  # card / credit card -> Card, and so on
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
    return read_table('silver', table).select(key, F.lit(True).alias(flag))   # e.g. member_id, _member_ok=True


def check_registrations(regs):
    """Add reject_reason: missing or unknown member, unknown event, bad amount, bad date."""
    return (regs
        .join(known('members', 'member_id', '_member_ok'), 'member_id', 'left')   # flag stays null if member unknown
        .join(known('events', 'event_id', '_event_ok'), 'event_id', 'left')       # flag stays null if event unknown
        .withColumn('reject_reason',                                               # first rule that matches wins
            F.when(F.col('member_id').isNull(), 'missing_member')         # no member id at all
             .when(F.col('_member_ok').isNull(), 'unknown_member')        # member id not in silver.members
             .when(F.col('_event_ok').isNull(), 'unknown_event')          # event id not in silver.events
             .when(F.col('amount_paid').isNull() | (F.col('amount_paid') < 0), 'invalid_amount')  # missing or negative amount
             .when(F.col('registration_date').isNull(), 'invalid_date'))           # no match -> null = valid row
        .drop('_member_ok', '_event_ok'))                                          # helper flags not needed any more


def check_dues_payments(pays):
    """Add reject_reason: missing or unknown member, bad amount, bad date."""
    return (pays
        .join(known('members', 'member_id', '_member_ok'), 'member_id', 'left')  # flag stays null if member unknown
        .withColumn('reject_reason',                                      # first rule that matches wins
            F.when(F.col('member_id').isNull(), 'missing_member')         # no member id at all
             .when(F.col('_member_ok').isNull(), 'unknown_member')        # member id not in silver.members
             .when(F.col('amount').isNull() | (F.col('amount') <= 0), 'invalid_amount')  # missing, zero or negative amount
             .when(F.col('payment_date').isNull(), 'invalid_date'))       # no match -> null = valid row
        .drop('_member_ok'))                                              # helper flag not needed any more


# etl_config says WHICH tables to load; these two maps say HOW each table is cleaned and checked.
CLEANERS = {'members': clean_members, 'events': clean_events,             # table name -> its cleaning function
            'registrations': clean_registrations, 'dues_payments': clean_dues_payments}
CHECKS = {'registrations': check_registrations, 'dues_payments': check_dues_payments}  # only the tables that have reference checks

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: load one table: read new rows, clean, keep the newest per key, check, then MERGE or overwrite.
def load_silver(config_row, load_type):
    """Clean one table into silver. Results go to etl_run_log."""
    table, key = config_row.table_name, config_row.business_key           # e.g. members, member_id
    if table not in CLEANERS:                                             # etl_config row without rules
        raise ValueError(f'No cleaning rules for {table}: add a clean_{table} function to CLEANERS')
    watermark = get_watermark(table, 'silver')                            # last batch silver loaded, or None
    if watermark is None or not table_exists('silver', table):            # first run: rebuild in full
        load_type = 'full'                                                # so this run is full
    logger.info('silver.%s: %s load, watermark %s', table, load_type, watermark)   # what this run will do
    raw = read_table('bronze', table)                                     # all of bronze for this table
    if load_type == 'incremental':                                        # incremental: keep only new batches (next line)
        raw = raw.filter(F.col('_batch_id') > watermark)                  # only batches silver has not seen
    rows_read = raw.count()                                               # rows to process (Spark runs the read here)
    if rows_read == 0:                                                    # nothing new: log it, do not fail
        log_run(RUN_ID, 'silver', table, load_type, 'skipped', message='no new bronze rows')
        return
    new_watermark = raw.agg(F.max('_batch_id')).first()[0]                # newest batch in this load

    newest = latest_per_key(CLEANERS[table](raw), key)                    # clean, then one row per key
    if table in CHECKS:                                                   # registrations and dues have reference checks
        checked = CHECKS[table](newest)                                   # adds reject_reason (null = valid)
    else:
        checked = newest.withColumn('reject_reason', F.lit(None).cast('string'))   # no rules: every row valid
    checked = checked.drop(*AUDIT_COLUMNS).withColumn('_silver_loaded_at', F.current_timestamp()).cache()  # drop audit columns, stamp the load time, cache (used 3 times below)
    valid = checked.filter('reject_reason IS NULL').drop('reject_reason')  # rows that pass
    rejected = checked.filter('reject_reason IS NOT NULL')                 # rows that go to quarantine
    rows_valid, rows_rejected = valid.count(), rejected.count()           # how many good and how many bad rows

    if load_type == 'full':                                               # first run, or load_mode full
        write_table(valid, 'silver', table, 'overwrite')                  # rebuild, as in Session 1
        inserted, updated = rows_valid, 0                                 # a rebuild inserts every row
    else:
        inserted, updated = merge_upsert(valid, 'silver', table, key)     # insert new keys, update changed ones
    if table in CHECKS:                                                   # full: replace rejects, incremental: add
        write_table(rejected, 'silver', f'{table}_rejected', 'overwrite' if load_type == 'full' else 'append')
    checked.unpersist()                                                   # free the cached rows

    set_watermark(table, 'silver', new_watermark)                         # bookmark moves only after the writes
    log_run(RUN_ID, 'silver', table, load_type, 'succeeded', read=rows_read, inserted=inserted, updated=updated,  # record the result in etl_run_log
            rejected=rows_rejected, message=f'{rows_read - rows_valid - rows_rejected} duplicates removed')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: load every active table in load order (members and events before registrations and dues).
run_all_tables('silver', RUN_ID, load_mode, load_silver)                  # the loop itself lives in nb_common (Cell 5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: why were rows rejected? (unchanged from Session 1)
display(read_table('silver', 'registrations_rejected').groupBy('reject_reason').count().orderBy(F.desc('count')))  # rejected registrations per reason, most common first
display(read_table('silver', 'dues_payments_rejected').groupBy('reject_reason').count().orderBy(F.desc('count')))  # rejected dues payments per reason

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
