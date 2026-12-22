# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_cdf_explore: see exactly what changed (Delta change data feed)
# A Delta table normally stores only the **current** rows. With the **change data feed (CDF)** switched on,
# Delta also records **every row that changed**, like Track Changes in a document.
# 
# | `_change_type` | Meaning |
# |---|---|
# | `insert` | a new row |
# | `update_preimage` | the row **before** an update |
# | `update_postimage` | the row **after** an update |
# | `delete` | a removed row |
# 
# Every change row also carries `_commit_version` (which write) and `_commit_timestamp` (when).
# Run this after at least one batch has gone through the pipeline.

# PARAMETERS CELL ********************

table_to_explore = 'members'    # any silver table: members, events, registrations, dues_payments
key_column = 'member_id'        # its business key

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

# Cell 1: the table's history, one row per write (this is also what time travel uses).
if not SAFE_NAME_PATTERN.match(table_to_explore) or not SAFE_NAME_PATTERN.match(key_column):
    raise ValueError('table_to_explore and key_column must be simple snake_case names.')
require_tables('silver', [table_to_explore])

delta_table = DeltaTable.forPath(spark, table_path('silver', table_to_explore))
history = delta_table.history().select('version', 'timestamp', 'operation', 'operationMetrics')
display(history.orderBy('version'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: from which version is CDF available? The version right after "SET TBLPROPERTIES" (silver switches it on at its first incremental run).
cdf_on_version = (history.filter(F.col('operation') == 'SET TBLPROPERTIES')
                  .agg(F.max('version').alias('v')).first()['v'])
latest_version = history.agg(F.max('version').alias('v')).first()['v']
if cdf_on_version is None:
    raise RuntimeError(f'CDF was never switched on for silver.{table_to_explore}. Run nb_silver_clean incrementally first.')
CDF_START = cdf_on_version + 1
if CDF_START > latest_version:
    raise RuntimeError('No changes recorded yet. Run nb_generate_increment and the pipeline, then come back.')
print(f'CDF switched on at version {cdf_on_version}; changes recorded in versions {CDF_START} to {latest_version}.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: read the change feed: how many inserts and updates did each write make?
changes = (spark.read.format('delta')
           .option('readChangeFeed', 'true')               # ask for the changes, not the current rows
           .option('startingVersion', CDF_START)           # from this version onward
           .load(table_path('silver', table_to_explore)))
display(changes.groupBy('_commit_version', '_change_type').count().orderBy('_commit_version', '_change_type'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: before and after, side by side, for every updated row.
before = changes.filter(F.col('_change_type') == 'update_preimage')
after = changes.filter(F.col('_change_type') == 'update_postimage')
business_columns = [c for c in before.columns if not c.startswith('_') and c != key_column]
side_by_side = (before.alias('b')
    .join(after.alias('a'), [key_column, '_commit_version'])
    .select(key_column, '_commit_version',
            *[F.concat_ws(' -> ', F.col(f'b.{c}').cast('string'), F.col(f'a.{c}').cast('string')).alias(c)
              for c in business_columns]))
display(side_by_side.orderBy('_commit_version', key_column))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: only the latest write. This is how a downstream step would read "just what is new".
display(spark.read.format('delta')
        .option('readChangeFeed', 'true')
        .option('startingVersion', latest_version)
        .load(table_path('silver', table_to_explore))
        .groupBy('_change_type').count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: time travel: the table as it was before the incremental loads, compared with now.
before_batches = (spark.read.format('delta')
                  .option('versionAsOf', cdf_on_version)    # the table exactly as it was at that version
                  .load(table_path('silver', table_to_explore)))
print(f'silver.{table_to_explore}: {before_batches.count():,} rows at version {cdf_on_version}, '
      f'{read_table("silver", table_to_explore).count():,} rows now (version {latest_version}).')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Why silver must MERGE, not overwrite
# The next cell copies `silver.members` into a scratch table, switches CDF on, then **overwrites** it with the
# same rows. Nothing really changed, yet the change feed reports every row as removed and added again.
# That is why Session 2 replaced overwrite with MERGE in silver. The scratch table is deleted afterwards.

# CELL ********************

# Cell 7: the overwrite trap, on a scratch copy (your real tables are not touched).
SCRATCH = 'zz_cdf_overwrite_demo'
try:
    write_table(read_table('silver', 'members'), 'silver', SCRATCH, 'overwrite')
    enable_cdf('silver', SCRATCH)
    write_table(read_table('silver', 'members'), 'silver', SCRATCH, 'overwrite')    # same rows, rewritten
    display(spark.read.format('delta').option('readChangeFeed', 'true').option('startingVersion', 2)
            .load(table_path('silver', SCRATCH)).groupBy('_change_type').count())
finally:
    notebookutils.fs.rm(table_path('silver', SCRATCH), True)                         # always clean up
    logger.info('Scratch table %s removed', SCRATCH)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Stretch: how gold could become incremental
# Gold rebuilds in full today. When gold grows, it could read the change feed of each silver table since the
# version it last processed (stored as a watermark, like bronze and silver do), and refresh only the members
# that changed. The next cell lists those members.

# CELL ********************

# Cell 8: which members would an incremental gold refresh? Changed members, plus members with new registrations or dues.
def changed_member_ids(table):
    """Distinct member_id values inserted or updated in a silver table since CDF was switched on."""
    table_history = DeltaTable.forPath(spark, table_path('silver', table)).history()
    start = table_history.filter(F.col('operation') == 'SET TBLPROPERTIES').agg(F.max('version')).first()[0]
    latest = table_history.agg(F.max('version')).first()[0]
    if start is None or start + 1 > latest:                                   # CDF off, or no changes yet
        return spark.createDataFrame([], 'member_id string')
    return (spark.read.format('delta').option('readChangeFeed', 'true').option('startingVersion', start + 1)
            .load(table_path('silver', table))
            .filter(F.col('_change_type').isin('insert', 'update_postimage'))
            .select('member_id').distinct())


affected = (changed_member_ids('members')
            .union(changed_member_ids('registrations'))
            .union(changed_member_ids('dues_payments'))
            .distinct())
print(f'An incremental gold refresh would touch {affected.count():,} of '
      f'{read_table("silver", "members").count():,} members.')
display(affected.orderBy('member_id'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
