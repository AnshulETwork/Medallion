# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_generate_increment: the AMS sends a new daily batch
# Writes one batch of CSV files to `Files/landing/incremental/<batch_date>/` in `lh_bronze`.
# The same four files as Session 1, but small, with **new rows**, **changed rows** and **bad rows** mixed in.
# 
# | File | New | Changed (same key, new values) | Bad on purpose |
# |---|---|---|---|
# | members.csv | new members | status flips Active/Lapsed, some upgrade or change email | 2 exact duplicates, messy spellings |
# | events.csv | upcoming events | one event moves location | |
# | registrations.csv | sign-ups for the new events | earlier "Registered" become Attended / No Show | unknown member, unknown event, negative amount, 3 duplicates |
# | dues_payments.csv | new-join dues and renewals | | unknown member, missing amount, 2 duplicates |
# 
# Run it, then run the pipeline (or bronze, silver, gold). Use a **later batch_date** each time.

# PARAMETERS CELL ********************

batch_date = '2026-11-15'       # one folder per batch; use a later date each time (stay within 2026)
new_members = 30
changed_members = 15
new_events = 2
registrations_per_event = 60
changed_registrations = 10
renewals = 40
overwrite = False               # True = replace a batch folder that already exists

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

# Cell 1: check the inputs before writing anything.
import numpy as np                                                        # numpy: random numbers
import pandas as pd                                                       # pandas: small tables in memory

try:
    if not BATCH_FOLDER_PATTERN.match(batch_date):                        # batch_date must look like 2026-11-15
        raise ValueError(f"batch_date must look like 2026-11-15, not '{batch_date}'.")
    BATCH_DAY = pd.Timestamp(batch_date)                                    # also rejects impossible dates
    COUNTS = {'new_members': new_members, 'changed_members': changed_members, 'new_events': new_events,  # the count parameters, checked together
              'registrations_per_event': registrations_per_event, 'changed_registrations': changed_registrations,
              'renewals': renewals}
    for name, value in COUNTS.items():                                    # each count ...
        if not isinstance(value, int) or value < 0:                       # ... must be a whole number, 0 or more
            raise ValueError(f'{name} must be a whole number >= 0, not {value!r}.')
    BATCH_FOLDER = files_path(f"{SETTINGS['incremental_folder']}/{batch_date}")  # this batch's folder, e.g. .../incremental/2026-11-15
    if path_exists(BATCH_FOLDER) and not overwrite:
        raise ValueError(f'Batch {batch_date} already exists. Pick a later batch_date, or set overwrite = True.')
    require_tables('bronze', ['members', 'events', 'registrations', 'dues_payments'])  # bronze must be loaded first
    require_tables('silver', ['members', 'events', 'registrations'])      # silver too: changes are made to existing rows
except Exception as exc:
    logger.error('Input check failed: %s', exc)                           # log why it stopped
    raise

rng = np.random.default_rng(int(batch_date.replace('-', '')))   # seed from the date: same batch, same rows
logger.info('Generating batch %s into %s', batch_date, BATCH_FOLDER)      # show where the batch will go

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: what the source system already holds (current silver rows, highest IDs ever sent).
DUES_BY_TYPE = {'Student': 35, 'Professional': 150, 'Corporate': 400, 'Retired': 60}  # annual dues per membership type
PRICE_BY_TYPE = {'Webinar': 15, 'Workshop': 75, 'Chapter Meeting': 20, 'Annual Conference': 350}  # member price per event type
CITIES = ['Chicago', 'Austin', 'Seattle', 'Boston', 'Denver', 'Atlanta', 'Portland', 'Toronto', 'Pune', 'London']  # cities to pick from
FIRST_NAMES = ['Aarav', 'Priya', 'Liam', 'Olivia', 'Noah', 'Emma', 'Sofia', 'Mateo', 'Ava', 'Ethan']  # first names to pick from
LAST_NAMES = ['Sharma', 'Patel', 'Johnson', 'Garcia', 'Smith', 'Brown', 'Khan', 'Nguyen', 'Miller', 'Davis']  # last names to pick from
TOPICS = ['Membership Trends', 'Advocacy Day', 'Career Pathways', 'Ethics in Practice', 'Leadership Lab', 'Data Skills']  # event topics


def max_id_number(table, id_column):
    """Highest numeric part of an ID ever received in bronze, e.g. M00600 -> 600."""
    value = (read_table('bronze', table)                                  # from the bronze table ...
             .select(F.max(F.regexp_extract(F.upper(F.trim(id_column)), r'^[A-Z](\d+)$', 1).cast('int')).alias('n'))  # ... take the number part of every ID and keep the highest
             .first()['n'])                                               # ... as one value
    return int(value or 0)                                                # no rows yet -> 0


def next_ids(prefix, width, start_after, count):
    """count new IDs after the current highest one, e.g. M00601, M00602, ..."""
    return [f'{prefix}{n:0{width}d}' for n in range(start_after + 1, start_after + count + 1)]  # e.g. M + 00601 padded to 5 digits


try:
    silver_members = read_table('silver', 'members').toPandas()           # current silver members, as a pandas table
    silver_events = read_table('silver', 'events').toPandas()             # current silver events
    silver_regs = read_table('silver', 'registrations').toPandas()        # current silver registrations
    MAX_IDS = {'member': max_id_number('members', 'member_id'), 'event': max_id_number('events', 'event_id'),  # highest ID of each kind, so new IDs never clash
               'registration': max_id_number('registrations', 'registration_id'),
               'payment': max_id_number('dues_payments', 'payment_id')}
except Exception as exc:
    logger.error('Could not read the current data: %s', exc)              # log why it stopped
    raise

logger.info('Current silver: %d members, %d events, %d registrations | highest IDs %s',  # show what the source system holds now
            len(silver_members), len(silver_events), len(silver_regs), MAX_IDS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: small "mess" helpers, the same kinds of mistakes the AMS made in Session 1.
def fmt_date(d):
    """Mostly 2026-11-15, sometimes 15/11/2026 (the two layouts silver understands)."""
    return pd.Timestamp(d).strftime('%d/%m/%Y') if rng.random() < 0.15 else pd.Timestamp(d).strftime('%Y-%m-%d')  # about 15% get dd/mm/yyyy, the rest yyyy-mm-dd


def mess_text(s):
    """Sometimes UPPER, lower or padded with spaces."""
    r = rng.random()                                                      # one random number decides the mess
    return s.upper() if r < 0.10 else s.lower() if r < 0.18 else f'  {s} ' if r < 0.24 else s  # 10% UPPER, 8% lower, 6% padded with spaces, else unchanged


def pick(values, k):
    """k distinct values (fewer if there are not enough)."""
    values = list(values)                                                 # make it a list
    return list(rng.choice(values, min(k, len(values)), replace=False)) if values else []  # pick k without repeats (none if the list is empty)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: members, new joiners plus changes to existing members.
def build_members():
    """New members (join date in the last two weeks) and changed existing members."""
    rows = []                                                             # collected rows, one dict each
    for member_id in next_ids('M', 5, MAX_IDS['member'], new_members):    # one new member per new ID
        first, last = str(rng.choice(FIRST_NAMES)), str(rng.choice(LAST_NAMES))  # a random first and last name
        mtype = str(rng.choice(list(DUES_BY_TYPE), p=[0.20, 0.55, 0.10, 0.15]))  # a random type, 55% Professional
        rows.append({'member_id': member_id, 'first_name': mess_text(first), 'last_name': mess_text(last),  # add the new member
                     'email': f'{first.lower()}.{last.lower()}{member_id[1:]}@example.org',  # a unique email
                     'city': str(rng.choice(CITIES)),                     # a random city
                     'join_date': BATCH_DAY - pd.Timedelta(days=int(rng.integers(0, 14))),  # joined in the last two weeks
                     'membership_type': mtype.lower() if rng.random() < 0.3 else mtype, 'status': 'Active'})  # 30% of types in lower case; new members are Active
    for _, m in silver_members.sample(min(changed_members, len(silver_members)), random_state=int(rng.integers(1_000_000))).iterrows():  # pick existing members to change
        status = 'Lapsed' if m['member_status'] == 'Active' else 'Active'    # every change flips the status
        mtype = 'Professional' if m['membership_type'] == 'Student' else m['membership_type']   # students graduate
        email = m['email'] if rng.random() < 0.7 or m['email'] is None else m['email'].replace('@example.org', '@riverbend.org')  # 30% move to the riverbend.org domain
        rows.append({'member_id': m['member_id'], 'first_name': m['first_name'], 'last_name': m['last_name'],  # add the changed member
                     'email': email, 'city': m['city'], 'join_date': m['join_date'],
                     'membership_type': mtype, 'status': status})
    df = pd.DataFrame(rows)                                               # rows -> table
    df['join_date'] = [fmt_date(d) if pd.notna(d) else None for d in df['join_date']]  # dates as text, in mixed formats
    return pd.concat([df, df.sample(min(2, len(df)), random_state=1)], ignore_index=True) if len(df) else df   # 2 duplicates


members_batch = build_members()                                           # build members.csv
NEW_MEMBER_ROWS = members_batch.head(new_members)                         # the first rows are the new members
logger.info('members.csv: %d rows', len(members_batch))                   # show the row count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: events, upcoming events plus one correction to an existing event.
def build_events():
    """New events 5-14 days after the batch date, and one existing event that moved location."""
    rows = []                                                             # collected rows
    for event_id in next_ids('E', 3, MAX_IDS['event'], new_events):       # one new event per new ID
        etype = str(rng.choice(['Webinar', 'Workshop', 'Chapter Meeting']))  # a random type (no conference in a daily batch)
        edate = BATCH_DAY + pd.Timedelta(days=int(rng.integers(5, 15)))   # 5 to 14 days after the batch date
        rows.append({'event_id': event_id, 'event_name': f'{rng.choice(TOPICS)} {etype} {edate.year}',  # add the event
                     'event_type': etype.lower() if rng.random() < 0.25 else etype, 'event_date': edate,  # 25% of types in lower case
                     'location': 'Virtual' if etype == 'Webinar' else str(rng.choice(CITIES[:8])),  # webinars are online
                     'member_price': PRICE_BY_TYPE[etype]})               # the price for its type
    in_person = silver_events[silver_events['location'] != 'Virtual']     # existing events that have a place
    for _, e in in_person.sample(min(1, len(in_person)), random_state=int(rng.integers(1_000_000))).iterrows():  # pick one of them
        rows.append({'event_id': e['event_id'], 'event_name': e['event_name'], 'event_type': e['event_type'],  # same event, new location
                     'event_date': e['event_date'], 'location': str(rng.choice([c for c in CITIES if c != e['location']])),  # any other city
                     'member_price': e['member_price']})
    df = pd.DataFrame(rows)                                               # rows -> table
    if len(df):                                                           # only if there are rows
        df['event_date'] = [fmt_date(d) for d in df['event_date']]        # dates as text, in mixed formats
    return df


events_batch = build_events()                                             # build events.csv
NEW_EVENT_ROWS = events_batch.head(new_events)                            # the first rows are the new events
logger.info('events.csv: %d rows', len(events_batch))                     # show the row count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: registrations, sign-ups for the new events, outcomes of earlier events, a few bad rows.
def build_registrations():
    """New 'Registered' sign-ups, status updates for past events, and planted bad rows."""
    rows, next_reg = [], MAX_IDS['registration']                          # collected rows, and the highest registration number so far
    active_ids = list(silver_members.loc[silver_members['member_status'] == 'Active', 'member_id']) + list(NEW_MEMBER_ROWS['member_id'])  # active members, including the new ones
    new_ids = set(NEW_MEMBER_ROWS['member_id'])                               # new joiners sign up on the batch day

    def add(member_id, event_id, reg_date, status, amount):
        nonlocal next_reg                                                 # change the counter that lives outside this function
        next_reg += 1                                                     # next registration number
        rows.append({'registration_id': f'R{next_reg:06d}', 'member_id': member_id, 'event_id': event_id,  # add the row
                     'registration_date': reg_date, 'status': status, 'amount_paid': amount})

    for _, ev in NEW_EVENT_ROWS.iterrows():                                   # sign-ups for upcoming events
        for member_id in pick(active_ids, registrations_per_event):       # pick members for this event
            reg_date = BATCH_DAY if member_id in new_ids else BATCH_DAY - pd.Timedelta(days=int(rng.integers(0, 10)))  # new members sign up on the batch day, others up to 9 days before
            add(member_id, ev['event_id'], reg_date, 'Registered', float(PRICE_BY_TYPE[ev['event_type'].title()]))  # a Registered row at the event price

    past = silver_regs.merge(silver_events[['event_id', 'event_date']], on='event_id')  # existing registrations with their event date
    past = past[pd.to_datetime(past['event_date']) < BATCH_DAY]           # only events that have already happened
    todo = past[past['status'] == 'Registered']                               # events that have now happened
    if len(todo) < changed_registrations:                                     # top up with corrections
        todo = pd.concat([todo, past[past['status'] == 'No Show'].head(changed_registrations - len(todo))])  # add No Show rows to reach the count
    for _, r in todo.head(changed_registrations).iterrows():              # for each registration to update
        new_status = 'Attended' if r['status'] == 'No Show' or rng.random() < 0.75 else 'no-show'  # 75% Attended, else no-show (messy spelling)
        rows.append({'registration_id': r['registration_id'], 'member_id': r['member_id'], 'event_id': r['event_id'],  # same registration id, new status
                     'registration_date': r['registration_date'], 'status': new_status, 'amount_paid': r['amount_paid']})

    some_event = NEW_EVENT_ROWS['event_id'].iloc[0] if len(NEW_EVENT_ROWS) else silver_events['event_id'].max()  # an event to use for the bad rows
    some_member = active_ids[0] if active_ids else 'M00001'               # a member to use for the bad rows
    add('M99999', some_event, BATCH_DAY, 'Registered', 20.0)                  # bad: unknown member
    add(some_member, 'E999', BATCH_DAY, 'Registered', 20.0)                   # bad: unknown event
    add(some_member, some_event, BATCH_DAY, 'Registered', -20.0)              # bad: negative amount

    df = pd.DataFrame(rows)                                               # rows -> table
    df['registration_date'] = [fmt_date(d) for d in df['registration_date']]  # dates as text, in mixed formats
    return pd.concat([df, df.sample(min(3, len(df)), random_state=3)], ignore_index=True)   # 3 duplicates


regs_batch = build_registrations()                                        # build registrations.csv
logger.info('registrations.csv: %d rows', len(regs_batch))                # show the row count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 7: dues payments, new-join dues for every new member plus renewals, and two bad rows.
def build_payments():
    """New Join payments for new members, Renewal payments for active members, planted bad rows."""
    rows, next_pay = [], MAX_IDS['payment']                               # collected rows, and the highest payment number so far

    def add(member_id, pay_date, ptype, amount):
        nonlocal next_pay                                                 # change the counter that lives outside this function
        next_pay += 1                                                     # next payment number
        method = str(rng.choice(['Card', 'card', 'Credit Card', 'ACH', 'ach', 'Check', 'cheque']))  # a random method, in a messy spelling
        rows.append({'payment_id': f'P{next_pay:06d}', 'member_id': member_id, 'payment_date': pay_date,  # add the row
                     'payment_type': ptype, 'amount': amount, 'payment_method': method})

    for _, m in NEW_MEMBER_ROWS.iterrows():                               # every new member pays on joining ...
        add(m['member_id'], m['join_date'], 'New Join', float(DUES_BY_TYPE[m['membership_type'].strip().title()]))  # ... the dues for their type
    active = silver_members[silver_members['member_status'] == 'Active']  # active existing members
    for _, m in active.sample(min(renewals, len(active)), random_state=int(rng.integers(1_000_000))).iterrows():  # pick members who renew
        add(m['member_id'], fmt_date(BATCH_DAY - pd.Timedelta(days=int(rng.integers(0, 10)))), 'Renewal',  # renewal in the last 10 days
            float(DUES_BY_TYPE.get(m['membership_type'], 150)))           # the dues for their type (150 if unknown)
    add('M99999', fmt_date(BATCH_DAY), 'Renewal', 150.0)                      # bad: unknown member
    add(active['member_id'].iloc[0] if len(active) else 'M00001', fmt_date(BATCH_DAY), 'Renewal', None)   # bad: missing amount
    df = pd.DataFrame(rows)                                               # rows -> table
    return pd.concat([df, df.sample(min(2, len(df)), random_state=4)], ignore_index=True)   # 2 duplicates


pays_batch = build_payments()                                             # build dues_payments.csv
logger.info('dues_payments.csv: %d rows', len(pays_batch))                # show the row count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 8: write the four files into the batch folder.
BATCH_FILES = {'members.csv': members_batch, 'events.csv': events_batch,  # file name -> table to write
               'registrations.csv': regs_batch, 'dues_payments.csv': pays_batch}

try:
    for file_name, frame in BATCH_FILES.items():                          # each file
        if frame.empty:                                                       # skip files with nothing to send
            logger.info('%s: nothing to send in this batch', file_name)   # log it and skip
            continue
        notebookutils.fs.put(f'{BATCH_FOLDER}/{file_name}', frame.to_csv(index=False), True)   # True = overwrite
        logger.info('Wrote %s (%d rows)', file_name, len(frame))          # log the file written
except Exception as exc:
    logger.error('Writing batch %s failed: %s', batch_date, exc)          # log why it stopped
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 9: what silver should report after the pipeline runs (your checkpoint numbers).
expected = [                                                              # per table: rows in file, duplicates, inserted, updated, rejected
    ('members', len(members_batch), min(2, len(members_batch)), new_members, min(changed_members, len(silver_members)), 0),  # members: new ones inserted, changed ones updated
    ('events', len(events_batch), 0, new_events, len(events_batch) - new_events, 0),  # events: new ones inserted, the moved one updated
    ('registrations', len(regs_batch), 3, new_events * registrations_per_event, len(regs_batch) - 3 - new_events * registrations_per_event - 3, 3),  # registrations: sign-ups inserted, outcomes updated, 3 bad rows rejected
    ('dues_payments', len(pays_batch), 2, new_members + min(renewals, int((silver_members['member_status'] == 'Active').sum())), 0, 2),  # dues: every payment inserted, 2 bad rows rejected
]
display(spark.createDataFrame(expected, 'table string, rows_in_file long, duplicates long, expect_inserted long, expect_updated long, expect_rejected long'))  # show it as a table
for entry in notebookutils.fs.ls(BATCH_FOLDER):                           # list the files written
    print(f'{entry.name:22s} {entry.size:>9,} bytes')                     # name and size

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
