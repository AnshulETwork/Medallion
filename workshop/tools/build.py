"""Build the workshop outputs from the notebook sources in workshop/src.

Outputs (all generated, do not edit by hand):
  <folder>/<name>.Notebook/      every notebook as a Fabric Git item in its workspace folder (see NOTEBOOK_FOLDERS)
  workshop/import/<name>.ipynb   every notebook, for learners to import into their own workspace
  workshop/medallion_workshop_notebooks.zip   the import notebooks in one download (extract, then import the .ipynb files)
  workshop/booklet/index.html    the booklet, with {{code:<notebook>:<cell>}} placeholders filled in

Usage:  python workshop/tools/build.py
"""
import html
import json
import logging
import re
import sys
import uuid
import zipfile
from dataclasses import dataclass
from pathlib import Path

# Folder layout, relative to this script, so the repo can live anywhere.
SESSION_DIR = Path(__file__).resolve().parent.parent          # workshop/
REPO_DIR = SESSION_DIR.parent
SRC_DIR = SESSION_DIR / 'src'
IMPORT_DIR = SESSION_DIR / 'import'
IMPORT_ZIP = SESSION_DIR / 'medallion_workshop_notebooks.zip'   # beside import/, so it is never zipped into itself
BOOKLET_TEMPLATE = SESSION_DIR / 'booklet' / 'booklet.template.html'
BOOKLET_OUTPUT = SESSION_DIR / 'booklet' / 'index.html'

# Workspace folder of each notebook: one folder per medallion layer, helpers in 'shared'.
NOTEBOOK_FOLDERS = {
    'nb_bronze_ingest': 'bronze', 'nb_silver_clean': 'silver', 'nb_gold_model': 'gold',
    'nb_common': 'shared', 'nb_generate_raw_data': 'shared',
    'nb_generate_increment': 'shared',
}

# Every notebook in the workspace, with the description shown in Fabric.
NOTEBOOKS = {
    'nb_common': 'Shared settings and helpers. Loaded by other notebooks with %run.',
    'nb_generate_raw_data': 'Session 1: simulates the AMS full exports into Files/landing.',
    'nb_generate_increment': 'Simulates the AMS: writes one daily batch of new and changed rows.',
    'nb_bronze_ingest': 'Bronze: incremental append by batch watermark, or full reload.',
    'nb_silver_clean': 'Silver: clean new rows and MERGE, or full rebuild.',
    'nb_gold_model': 'Gold: full rebuild, config-driven and logged.',
}

PLATFORM_SCHEMA = 'https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json'
CELL_MARKER = re.compile(r'^# %%(?: \[(markdown|parameters)\])?\s*$')    # '# %%', '# %% [markdown]', '# %% [parameters]'
PLACEHOLDER = re.compile(r'\{\{code:([a-z_]+):([a-z0-9]+)\}\}')         # {{code:nb_bronze_ingest:2}}
CELL_LABEL = re.compile(r'^# Cell (\d+):')                               # first line of a numbered code cell

logging.basicConfig(level=logging.INFO, format='%(levelname)-7s %(message)s')
logger = logging.getLogger('build')


@dataclass
class Cell:
    """One notebook cell: kind is 'code', 'markdown' or 'parameters'."""
    kind: str
    source: str


def parse_source(path):
    """Split a '# %%' source file into cells."""
    cells, kind, lines = [], None, []
    for line in path.read_text(encoding='utf-8').splitlines():
        match = CELL_MARKER.match(line)
        if match:                                              # a marker closes the previous cell
            if kind is not None:
                cells.append(Cell(kind, '\n'.join(lines).strip('\n')))
            kind, lines = (match.group(1) or 'code'), []
        elif kind is not None:
            lines.append(line)
    if kind is not None:                                       # close the last cell
        cells.append(Cell(kind, '\n'.join(lines).strip('\n')))
    if not cells:
        raise ValueError(f'{path.name}: no cells found (cells start with "# %%").')
    return cells


def markdown_text(cell):
    """Markdown cells are written as '# ' comments in the source; strip that prefix."""
    return '\n'.join(line[2:] if line.startswith('# ') else line.lstrip('#') for line in cell.source.splitlines())


def check_syntax(name, cells):
    """Compile every Python cell (magic cells such as %run are skipped) so typos fail the build."""
    for index, cell in enumerate(cells, start=1):
        if cell.kind == 'markdown' or cell.source.lstrip().startswith('%'):
            continue
        try:
            compile(cell.source, f'{name} cell {index}', 'exec')
        except SyntaxError as exc:
            raise SyntaxError(f'{name}, cell {index}: {exc}') from exc


def fabric_notebook_content(cells):
    """Render cells in Fabric's Git format (notebook-content.py)."""
    meta_cell = ['# METADATA ********************', '', '# META {', '# META   "language": "python",',
                 '# META   "language_group": "synapse_pyspark"', '# META }']
    out = ['# Fabric notebook source', '', '# METADATA ********************', '', '# META {',
           '# META   "kernel_info": {', '# META     "name": "synapse_pyspark"', '# META   },',
           '# META   "dependencies": {}', '# META }']
    for cell in cells:
        if cell.kind == 'markdown':
            out += ['', '# MARKDOWN ********************', '']
            out += [f'# {line}' for line in markdown_text(cell).splitlines()]   # blank lines stay '# ' (Fabric's form)
            continue
        header = '# PARAMETERS CELL ********************' if cell.kind == 'parameters' else '# CELL ********************'
        out += ['', header, '', cell.source, ''] + meta_cell
    return '\n'.join(out) + '\n'


def platform_file(item_dir, name, description):
    """Write .platform, keeping the existing logicalId so Fabric sees the same item on every build."""
    path = item_dir / '.platform'
    logical_id = str(uuid.uuid4())
    if path.exists():                                          # reuse the id: a new id would mean a new item
        try:
            logical_id = json.loads(path.read_text(encoding='utf-8'))['config']['logicalId']
        except (KeyError, json.JSONDecodeError) as exc:
            logger.warning('%s: unreadable .platform (%s), creating a new logicalId', name, exc)
    platform = {'$schema': PLATFORM_SCHEMA,
                'metadata': {'type': 'Notebook', 'displayName': name, 'description': description},
                'config': {'version': '2.0', 'logicalId': logical_id}}
    path.write_text(json.dumps(platform, indent=2), encoding='utf-8')     # Fabric writes no trailing newline


def ipynb(cells):
    """Render cells as a Jupyter notebook that Fabric can import (parameters cell tagged)."""
    nb_cells = []
    for cell in cells:
        lines = (markdown_text(cell) if cell.kind == 'markdown' else cell.source).splitlines(keepends=True)
        if cell.kind == 'markdown':
            nb_cells.append({'cell_type': 'markdown', 'metadata': {}, 'source': lines})
        else:
            metadata = {'tags': ['parameters']} if cell.kind == 'parameters' else {}
            nb_cells.append({'cell_type': 'code', 'metadata': metadata, 'source': lines,
                             'execution_count': None, 'outputs': []})
    return {'nbformat': 4, 'nbformat_minor': 5, 'cells': nb_cells,
            'metadata': {'kernelspec': {'name': 'synapse_pyspark', 'display_name': 'Synapse PySpark'},
                         'language_info': {'name': 'python'}}}


def build_import_zip(names):
    """Zip the import notebooks flat (no folders), so learners extract and select them all at once."""
    tmp_path = IMPORT_ZIP.with_suffix('.zip.tmp')                  # write aside first: a failed build leaves the old zip intact
    try:
        with zipfile.ZipFile(tmp_path, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
            for name in names:                                     # only the notebooks this build produced, in NOTEBOOKS order
                notebook = IMPORT_DIR / f'{name}.ipynb'
                archive.write(notebook, arcname=notebook.name)     # arcname drops the folder path
        tmp_path.replace(IMPORT_ZIP)                               # swap the finished zip into place
    except OSError as exc:
        tmp_path.unlink(missing_ok=True)                           # remove the partial file, then fail the build
        raise OSError(f'Could not write {IMPORT_ZIP.name}: {exc}') from exc
    logger.info('Import zip written: %s (%d notebooks)', IMPORT_ZIP.relative_to(REPO_DIR), len(names))


def find_cell(notebooks, name, ref):
    """Resolve a booklet placeholder: 'params', 'run' (the %run cell) or a cell number from '# Cell N:'."""
    cells = notebooks.get(name)
    if cells is None:
        raise KeyError(f'Booklet refers to unknown notebook {name}.')
    for cell in cells:
        first = cell.source.splitlines()[0] if cell.source else ''
        if ref == 'params' and cell.kind == 'parameters':
            return cell.source
        if ref == 'run' and first.startswith('%run'):
            return cell.source
        label = CELL_LABEL.match(first)
        if label and label.group(1) == ref and cell.kind == 'code':
            return cell.source
    raise KeyError(f'Booklet refers to {name}:{ref}, which does not exist.')


def build_booklet(notebooks):
    """Fill every {{code:...}} placeholder in the booklet template with a copyable code block."""
    if not BOOKLET_TEMPLATE.exists():
        logger.warning('No booklet template at %s, skipping the booklet', BOOKLET_TEMPLATE)
        return
    template = BOOKLET_TEMPLATE.read_text(encoding='utf-8')

    def render(match):
        code = find_cell(notebooks, match.group(1), match.group(2))
        return f'<div class="code"><button>Copy</button><pre><code>{html.escape(code)}</code></pre></div>'

    BOOKLET_OUTPUT.write_text(PLACEHOLDER.sub(render, template), encoding='utf-8')
    logger.info('Booklet written: %s', BOOKLET_OUTPUT.relative_to(REPO_DIR))


def main():
    """Parse, check and render every notebook, then the import zip and the booklet."""
    notebooks = {}
    for name, description in NOTEBOOKS.items():
        cells = parse_source(SRC_DIR / f'{name}.py')
        check_syntax(name, cells)
        notebooks[name] = cells
        item_dir = REPO_DIR / NOTEBOOK_FOLDERS[name] / f'{name}.Notebook'    # the layer's workspace folder
        item_dir.mkdir(parents=True, exist_ok=True)
        (item_dir / 'notebook-content.py').write_text(fabric_notebook_content(cells), encoding='utf-8')
        platform_file(item_dir, name, description)
        IMPORT_DIR.mkdir(parents=True, exist_ok=True)
        (IMPORT_DIR / f'{name}.ipynb').write_text(json.dumps(ipynb(cells), indent=1) + '\n', encoding='utf-8')
        logger.info('%-22s %2d cells -> %s', name, len(cells), item_dir.relative_to(REPO_DIR))
    build_import_zip(list(notebooks))
    build_booklet(notebooks)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:                                   # report clearly and fail the build
        logger.error('Build failed: %s', exc)
        sys.exit(1)
