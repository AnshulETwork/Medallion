# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_deploy_pipeline: create or update pl_riverbend_medallion (presenter, run once)
# Creates the Session 1 pipeline (Bronze, then Silver, then Gold, each on success) with the Session 2 additions:
# a `load_mode` pipeline parameter and the pipeline's RunId passed to every notebook as `run_id`.
# 
# A pipeline points at notebooks by their item IDs, which differ in every workspace. This notebook looks them up
# here, so the definition always matches this workspace. Afterwards, commit the pipeline from **Source control**.
# 
# The daily schedule (Session 1, Step 7.6) is set in the pipeline's **Schedule** menu.

# PARAMETERS CELL ********************

pipeline_name = 'pl_riverbend_medallion'
bronze_notebook = 'nb_bronze_ingest'
silver_notebook = 'nb_silver_clean'
gold_notebook = 'nb_gold_model'
default_load_mode = 'config'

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

# Cell 1: find this workspace and the three notebooks by name.
import base64
import json
import time

import sempy.fabric as fabric

WORKSPACE_ID = notebookutils.runtime.context['currentWorkspaceId']
client = fabric.FabricRestClient()


def list_items(item_type):
    """Items of one type in this workspace, as {display name: id}."""
    response = client.get(f'/v1/workspaces/{WORKSPACE_ID}/items?type={item_type}')
    if response.status_code != 200:
        raise RuntimeError(f'Listing {item_type} items failed: {response.status_code} {response.text}')
    return {item['displayName']: item['id'] for item in response.json().get('value', [])}


try:
    notebooks = list_items('Notebook')
    missing = [n for n in (bronze_notebook, silver_notebook, gold_notebook) if n not in notebooks]
    if missing:
        raise RuntimeError(f'Notebooks not found in this workspace: {missing}. Sync from Git first.')
    if default_load_mode not in LOAD_MODES:
        raise ValueError(f'default_load_mode must be one of {LOAD_MODES}.')
except Exception as exc:
    logger.error('Pre-checks failed: %s', exc)
    raise
logger.info('Notebook ids: %s', {n: notebooks[n] for n in (bronze_notebook, silver_notebook, gold_notebook)})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: the pipeline definition. Three notebook activities chained "on success", plus parameters.
def expression(value):
    """A base parameter whose value is a pipeline expression, e.g. @pipeline().RunId."""
    return {'value': {'value': value, 'type': 'Expression'}, 'type': 'string'}


def notebook_activity(name, notebook_name, after, parameters):
    """One Notebook activity that runs after another one succeeded."""
    return {
        'name': name,
        'type': 'TridentNotebook',
        'dependsOn': [{'activity': after, 'dependencyConditions': ['Succeeded']}] if after else [],
        'policy': {'timeout': '0.12:00:00', 'retry': 0, 'retryIntervalInSeconds': 30,
                   'secureOutput': False, 'secureInput': False},
        'typeProperties': {'notebookId': notebooks[notebook_name], 'workspaceId': WORKSPACE_ID,
                           'parameters': parameters},
    }


RUN_ID_PARAM = {'run_id': expression('@pipeline().RunId')}
LOAD_MODE_PARAM = {'load_mode': expression('@pipeline().parameters.load_mode')}
pipeline_definition = {'properties': {
    'activities': [
        notebook_activity('Bronze', bronze_notebook, None, {**RUN_ID_PARAM, **LOAD_MODE_PARAM}),
        notebook_activity('Silver', silver_notebook, 'Bronze', {**RUN_ID_PARAM, **LOAD_MODE_PARAM}),
        notebook_activity('Gold', gold_notebook, 'Silver', RUN_ID_PARAM),
    ],
    'parameters': {'load_mode': {'type': 'string', 'defaultValue': default_load_mode}},
}}
print(json.dumps(pipeline_definition, indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: create the pipeline, or update its definition if it already exists.
def definition_body():
    """The pipeline definition as the REST API expects it (one base64 part)."""
    payload = base64.b64encode(json.dumps(pipeline_definition).encode('utf-8')).decode('ascii')
    return {'parts': [{'path': 'pipeline-content.json', 'payload': payload, 'payloadType': 'InlineBase64'}]}


def wait_if_accepted(response, action):
    """Creation can run in the background (HTTP 202): wait for it to finish."""
    if response.status_code in (200, 201):
        return
    if response.status_code != 202:
        raise RuntimeError(f'{action} failed: {response.status_code} {response.text}')
    location = response.headers.get('Location') or ''
    location = location[location.find('/v1/'):] if '/v1/' in location else None   # client wants a relative path
    for _ in range(30):                                                        # up to about 60 seconds
        time.sleep(2)
        state = client.get(location).json().get('status') if location else 'Succeeded'
        if state in ('Succeeded', 'Completed'):
            return
        if state == 'Failed':
            raise RuntimeError(f'{action} failed while running in the background.')
    raise TimeoutError(f'{action} did not finish in time; check the workspace.')


try:
    existing = list_items('DataPipeline')
    if pipeline_name in existing:
        response = client.post(f'/v1/workspaces/{WORKSPACE_ID}/items/{existing[pipeline_name]}/updateDefinition',
                               json={'definition': definition_body()})
        wait_if_accepted(response, 'Updating the pipeline')
        logger.info('Updated %s', pipeline_name)
    else:
        response = client.post(f'/v1/workspaces/{WORKSPACE_ID}/items',
                               json={'displayName': pipeline_name, 'type': 'DataPipeline',
                                     'description': 'Riverbend medallion: bronze, silver, gold (incremental by default).',
                                     'definition': definition_body()})
        wait_if_accepted(response, 'Creating the pipeline')
        logger.info('Created %s', pipeline_name)
except Exception as exc:
    logger.error('Deploying %s failed: %s', pipeline_name, exc)
    raise

print(f'Done. Open {pipeline_name}, check the three activities, then commit it from Source control.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
