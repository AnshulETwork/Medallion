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
# Run this after at least one incremental batch has gone through the pipeline.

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

# Cell 1: the table's history, one row per write (time travel uses these version numbers).
require_tables('silver', [table_to_explore])                              # stop clearly if the table is missing
PATH = table_path('silver', table_to_explore)                             # OneLake path of the silver table
history = DeltaTable.forPath(spark, PATH).history()                       # every write, newest first
display(history.select('version', 'timestamp', 'operation', 'operationMetrics').orderBy('version'))  # version, time, operation (WRITE, MERGE ...), row counts

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: CDF starts right after the last "SET TBLPROPERTIES" (silver switches it on after each full load).
cdf_on = history.filter("operation = 'SET TBLPROPERTIES'").agg(F.max('version')).first()[0]   # version that switched CDF on
latest = history.agg(F.max('version')).first()[0]                         # newest version of the table
if cdf_on is None or cdf_on == latest:                                    # CDF off, or no change since
    raise RuntimeError('No changes recorded yet. Run nb_generate_increment and the pipeline, then come back.')
print(f'CDF switched on at version {cdf_on}; changes recorded in versions {cdf_on + 1} to {latest}.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: read the change feed: how many inserts and updates did each write make?
changes = (spark.read.format('delta')                                     # read the silver table ...
           .option('readChangeFeed', 'true')                              # ask for the changes, not the current rows
           .option('startingVersion', cdf_on + 1)                         # from the first write after CDF was on
           .load(PATH))                                                   # ... from its OneLake path
display(changes.groupBy('_commit_version', '_change_type').count().orderBy('_commit_version', '_change_type'))  # inserts and updates per write

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: before and after, side by side, for every updated row.
before = changes.filter("_change_type = 'update_preimage'")               # the row before the update
after = changes.filter("_change_type = 'update_postimage'")               # the same row after the update
columns = [c for c in before.columns if not c.startswith('_') and c != key_column]   # business columns only
side_by_side = (before.alias('b')                                         # b = before, a = after
    .join(after.alias('a'), [key_column, '_commit_version'])              # pair them: same key, same write
    .select(key_column, '_commit_version',                                # key and write number first ...
            *[F.concat_ws(' -> ', F.col(f'b.{c}').cast('string'), F.col(f'a.{c}').cast('string')).alias(c)  # ... then one "old -> new" column per business column
              for c in columns]))                                         # each cell shows old -> new
display(side_by_side.orderBy('_commit_version', key_column))              # sorted by write, then key

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: only the latest write. This is how a downstream step reads "just what is new".
latest_changes = spark.read.format('delta').option('readChangeFeed', 'true').option('startingVersion', latest).load(PATH)  # changes of the newest version only
display(latest_changes.groupBy('_change_type').count())                   # how many of each change type

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: time travel: the table before the incremental loads, compared with now.
old_rows = spark.read.format('delta').option('versionAsOf', cdf_on).load(PATH).count()   # rows at that version
new_rows = read_table('silver', table_to_explore).count()                                # rows now
print(f'silver.{table_to_explore}: {old_rows:,} rows at version {cdf_on}, {new_rows:,} rows now (version {latest}).')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Why silver must MERGE, not overwrite
# The next cell copies `silver.members` into a scratch table, switches CDF on, then **overwrites** it with the
# same rows. Nothing really changed, yet the change feed reports every row as deleted and inserted again.
# That is why Session 2 replaced overwrite with MERGE in silver. The scratch table is deleted afterwards.

# CELL ********************

# Cell 7: the overwrite trap, on a scratch copy (your real tables are not touched).
SCRATCH = 'zz_cdf_overwrite_demo'                                         # temporary table, deleted at the end
try:
    write_table(read_table('silver', 'members'), 'silver', SCRATCH)       # version 0: the copy
    enable_cdf('silver', SCRATCH)                                         # version 1: CDF on
    write_table(read_table('silver', 'members'), 'silver', SCRATCH)       # version 2: same rows, overwritten
    trap = spark.read.format('delta').option('readChangeFeed', 'true').option('startingVersion', 2)  # changes from version 2 (the overwrite)
    display(trap.load(table_path('silver', SCRATCH)).groupBy('_change_type').count())   # every row "changed"
finally:
    notebookutils.fs.rm(table_path('silver', SCRATCH), True)              # always delete the scratch table
    logger.info('Scratch table %s removed', SCRATCH)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
