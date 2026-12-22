# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_gold_model (Session 2): still a full rebuild, now config-driven and logged
# **What changed since Session 1:** only Cell 1 and Cell 4.
# - Cell 1: lakehouse names come from `vl_riverbend`; every gold table is logged in `etl_run_log`.
# - Cell 4: the date range of `dim_date` comes from the data instead of hardcoded dates.
# 
# **Why gold stays a full rebuild:** gold is small and rebuilt from silver in seconds, and rebuilding every
# table together keeps the surrogate keys consistent. Load incrementally where the volume is (bronze, silver);
# rebuild where it is small (gold). See nb_cdf_explore for how gold could go incremental later.

# PARAMETERS CELL ********************

run_id = 'manual'       # the pipeline passes @pipeline().RunId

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

# Cell 1: setup. Same helper names as Session 1, so Cells 2 to 8 do not change.
RUN_ID = resolve_run_id(run_id)                                  # one id for every log row of this run


def silver(table_name):
    """Read a silver table (lakehouse name from the variable library)."""
    return read_table('silver', table_name)


def save_gold(df, table_name):
    """Rebuild a gold table, print its row count and log it."""
    try:
        write_table(df, 'gold', table_name, 'overwrite')         # gold is always a full rebuild
        rows = read_table('gold', table_name).count()            # count what was saved
        print(f'lh_gold: {table_name:24s} {rows:>7,} rows')
        log_run(RUN_ID, 'gold', table_name, 'full', 'succeeded', inserted=rows)
    except Exception as exc:                                     # log the failure, then stop the notebook
        log_run(RUN_ID, 'gold', table_name, 'full', 'failed', message=str(exc))
        raise


def date_key(col_name):
    """2025-03-15 -> 20250315 (an easy, sortable key for the date table)."""
    return F.date_format(F.col(col_name), 'yyyyMMdd').cast('int')    # format as text yyyyMMdd, then make it a number

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: dim_member (unchanged). One row per member, with a numeric surrogate key.
dim_member = (silver('members')
    .withColumn('member_key', F.row_number().over(Window.orderBy('member_id')).cast('int'))   # 1, 2, 3 ... in member_id order
    .select('member_key', 'member_id',
            F.concat_ws(' ', 'first_name', 'last_name').alias('full_name'),   # "Priya" + "Sharma" -> "Priya Sharma"
            'email', 'city', 'join_date',
            F.year('join_date').alias('join_year'),                       # 2024-05-01 -> 2024
            'membership_type', 'member_status'))
save_gold(dim_member, 'dim_member')                                       # write, count and log

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: dim_event (unchanged). One row per event, with a numeric surrogate key.
dim_event = (silver('events')
    .withColumn('event_key', F.row_number().over(Window.orderBy('event_id')).cast('int'))     # 1, 2, 3 ... in event_id order
    .select('event_key', 'event_id', 'event_name', 'event_type', 'event_date', 'location', 'member_price'))
save_gold(dim_event, 'dim_event')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: dim_date. The range now comes from the data: 1 January of the first year to 31 December of the last.
date_columns = [('members', 'join_date'), ('events', 'event_date'),       # every date column in silver
                ('registrations', 'registration_date'), ('dues_payments', 'payment_date')]
bounds = [silver(t).agg(F.min(c).alias('lo'), F.max(c).alias('hi')).first() for t, c in date_columns]   # earliest and latest date per table
first_year = min(b['lo'].year for b in bounds if b['lo'])                          # earliest year in the data
last_year = max([b['hi'].year for b in bounds if b['hi']] + [datetime.now().year]) # latest year, at least this year

dim_date = (spark.sql(f"SELECT explode(sequence(to_date('{first_year}-01-01'), to_date('{last_year}-12-31'), interval 1 day)) AS date")   # one row per day
    .select(
        date_key('date').alias('date_key'),                               # 20250315
        'date',
        F.year('date').alias('year'),                                     # 2025
        F.quarter('date').alias('quarter'),                               # 1 to 4
        F.month('date').alias('month_number'),                            # 1 to 12
        F.date_format('date', 'MMMM').alias('month_name'),                # March
        F.date_format('date', 'yyyy-MM').alias('year_month'),             # 2025-03
        F.date_format('date', 'EEEE').alias('day_name'),                  # Saturday
        F.dayofweek('date').isin(1, 7).alias('is_weekend')))              # Spark counts Sunday = 1, Saturday = 7
save_gold(dim_date, 'dim_date')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: fact_event_registration (unchanged). One row per registration, with keys to the dimensions.
fact_event_registration = (silver('registrations')
    .filter(F.col('status') != 'Cancelled')                               # business rule: cancelled = not a registration
    .join(dim_member.select('member_id', 'member_key'), 'member_id')      # swap member_id for member_key
    .join(dim_event.select('event_id', 'event_key'), 'event_id')          # swap event_id for event_key
    .select('registration_id', 'member_key', 'event_key',
            date_key('registration_date').alias('date_key'),              # link to dim_date
            F.col('status').alias('registration_status'),
            F.when(F.col('status') == 'Attended', 1).otherwise(0).alias('attended_flag'),   # 1 = attended, so SUM counts attendees
            'amount_paid'))
save_gold(fact_event_registration, 'fact_event_registration')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: fact_dues_payment (unchanged). One row per dues payment.
fact_dues_payment = (silver('dues_payments')
    .join(dim_member.select('member_id', 'member_key'), 'member_id')      # swap member_id for member_key
    .select('payment_id', 'member_key',
            date_key('payment_date').alias('date_key'),                   # link to dim_date
            'payment_type', 'payment_method', 'amount'))
save_gold(fact_dues_payment, 'fact_dues_payment')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 7: member_engagement (unchanged). One row per member: activity totals and a tier.
reg_stats = (fact_event_registration.groupBy('member_key')                # per member ...
    .agg(F.count('registration_id').alias('events_registered'),           # ... how many sign-ups
         F.sum('attended_flag').alias('events_attended'),                 # ... how many attended
         F.sum('amount_paid').alias('event_spend')))                      # ... how much spent on events

dues_stats = (fact_dues_payment.groupBy('member_key')                     # per member ...
    .agg(F.sum('amount').alias('total_dues_paid'),                        # ... total dues
         F.count('payment_id').alias('dues_payments')))                   # ... number of payments

member_engagement = (dim_member.select('member_key')                      # start from every member
    .join(reg_stats, 'member_key', 'left')                                # left join: keep members with no events
    .join(dues_stats, 'member_key', 'left')                               # left join: keep members with no payments
    .fillna(0)                                                            # no activity -> 0, not null
    .withColumn('engagement_tier',                                        # first matching rule wins
        F.when(F.col('events_attended') >= 4, 'High')
         .when(F.col('events_attended') >= 2, 'Medium')
         .when(F.col('events_attended') >= 1, 'Low')
         .otherwise('Inactive')))
save_gold(member_engagement, 'member_engagement')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 8: answer two business questions with SQL.
# Temp views make it work with or without lh_gold as the default lakehouse (Session 1 relied on the default).
for name in ['fact_dues_payment', 'fact_event_registration', 'dim_date', 'dim_event']:
    read_table('gold', name).createOrReplaceTempView(name)                # SQL can now say FROM fact_dues_payment

# Question 1: dues revenue per year.
display(spark.sql("""
    SELECT d.year,
           COUNT(*)                       AS payments,
           ROUND(SUM(f.amount), 0)        AS dues_revenue
    FROM   fact_dues_payment f
    JOIN   dim_date d ON f.date_key = d.date_key
    GROUP  BY d.year
    ORDER  BY d.year
"""))

# Question 2: registrations and attendance rate per event type.
display(spark.sql("""
    SELECT e.event_type,
           COUNT(*)                                   AS registrations,
           ROUND(100.0 * SUM(f.attended_flag) / COUNT(*), 1) AS attendance_rate_pct
    FROM   fact_event_registration f
    JOIN   dim_event e ON f.event_key = e.event_key
    GROUP  BY e.event_type
    ORDER  BY registrations DESC
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
