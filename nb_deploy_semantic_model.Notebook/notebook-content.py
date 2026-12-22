# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_deploy_semantic_model: create sm_riverbend_membership (presenter, run once)
# Builds the Session 1 semantic model (Step 6.1 to 6.3) with code: a **Direct Lake** model on the six gold tables,
# the six relationships and the six DAX measures. Run it **after** the pipeline has filled `lh_gold`.
# 
# It uses Semantic Link Labs (`sempy_labs`). Safe to run again: it only adds what is missing.
# The report (Session 1, Step 6.4) is still built by hand, which takes about ten minutes.

# CELL ********************

%pip install -q semantic-link-labs

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

model_name = 'sm_riverbend_membership'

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

# Cell 1: the model as data: tables, relationships and measures from Session 1, Step 6.
import sempy.fabric as fabric
import sempy_labs as labs
from sempy_labs.directlake import generate_direct_lake_semantic_model
from sempy_labs.tom import connect_semantic_model

GOLD_TABLES = ['dim_member', 'dim_event', 'dim_date', 'fact_event_registration', 'fact_dues_payment', 'member_engagement']
RELATIONSHIPS = [   # (from table, from column, to table, to column, from cardinality, to cardinality)
    ('fact_event_registration', 'member_key', 'dim_member', 'member_key', 'Many', 'One'),
    ('fact_event_registration', 'event_key', 'dim_event', 'event_key', 'Many', 'One'),
    ('fact_event_registration', 'date_key', 'dim_date', 'date_key', 'Many', 'One'),
    ('fact_dues_payment', 'member_key', 'dim_member', 'member_key', 'Many', 'One'),
    ('fact_dues_payment', 'date_key', 'dim_date', 'date_key', 'Many', 'One'),
    ('member_engagement', 'member_key', 'dim_member', 'member_key', 'One', 'One'),
]
MEASURES = [        # (table, name, DAX, format string)
    ('fact_dues_payment', 'Dues Revenue', 'SUM(fact_dues_payment[amount])', '\\$#,0'),
    ('fact_event_registration', 'Event Revenue', 'SUM(fact_event_registration[amount_paid])', '\\$#,0'),
    ('fact_event_registration', 'Registrations', 'COUNTROWS(fact_event_registration)', '#,0'),
    ('fact_event_registration', 'Attendees', 'SUM(fact_event_registration[attended_flag])', '#,0'),
    ('fact_event_registration', 'Attendance Rate', 'DIVIDE([Attendees], [Registrations])', '0.0%'),
    ('dim_member', 'Active Members', 'CALCULATE(COUNTROWS(dim_member), dim_member[member_status] = "Active")', '#,0'),
]
WORKSPACE_ID = notebookutils.runtime.context['currentWorkspaceId']

require_tables('gold', GOLD_TABLES)    # the pipeline must have run first
logger.info('All six gold tables found in %s', SETTINGS['gold_lakehouse'])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: create the Direct Lake model on lh_gold (skipped if it already exists).
try:
    existing_models = set(fabric.list_datasets(workspace=WORKSPACE_ID)['Dataset Name'])
    if model_name in existing_models:
        logger.info('%s already exists: keeping it, adding anything missing', model_name)
    else:
        generate_direct_lake_semantic_model(dataset=model_name, lakehouse_tables=GOLD_TABLES,
                                            workspace=WORKSPACE_ID, lakehouse=SETTINGS['gold_lakehouse'],
                                            schema=SETTINGS['table_schema'])
        logger.info('Created Direct Lake model %s', model_name)
except Exception as exc:
    logger.error('Creating %s failed: %s. Fallback: Session 1, Step 6.1 by hand.', model_name, exc)
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: add the relationships and measures that are missing.
try:
    with connect_semantic_model(dataset=model_name, readonly=False, workspace=WORKSPACE_ID) as tom:
        have = {(r.FromTable.Name, r.FromColumn.Name, r.ToTable.Name, r.ToColumn.Name) for r in tom.model.Relationships}
        for f_table, f_col, t_table, t_col, f_card, t_card in RELATIONSHIPS:
            if (f_table, f_col, t_table, t_col) not in have:
                tom.add_relationship(from_table=f_table, from_column=f_col, to_table=t_table, to_column=t_col,
                                     from_cardinality=f_card, to_cardinality=t_card,
                                     cross_filtering_behavior='OneDirection')
                logger.info('Relationship %s[%s] -> %s[%s]', f_table, f_col, t_table, t_col)
        have_measures = {m.Name for m in tom.all_measures()}
        for table, name, dax, fmt in MEASURES:
            if name not in have_measures:
                tom.add_measure(table_name=table, measure_name=name, expression=dax, format_string=fmt)
                logger.info('Measure [%s] in %s', name, table)
except Exception as exc:
    logger.error('Adding relationships or measures failed: %s. Fallback: Session 1, Steps 6.2 and 6.3.', exc)
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: refresh (Direct Lake "frames" the latest gold data) and check a measure.
try:
    labs.refresh_semantic_model(dataset=model_name, workspace=WORKSPACE_ID)
    display(fabric.evaluate_dax(model_name, 'EVALUATE ROW("Dues Revenue", [Dues Revenue], "Active Members", [Active Members], "Attendance Rate", [Attendance Rate])',
                                workspace=WORKSPACE_ID))
except Exception as exc:
    logger.error('Refresh or check failed: %s', exc)
    raise

print(f'Done. Build the report on {model_name} (Session 1, Step 6.4), save it as rpt_riverbend_membership, '
      'then commit the model and report from Source control.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
