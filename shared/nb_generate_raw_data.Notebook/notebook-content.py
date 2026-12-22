# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_generate_raw_data: the AMS exports (Session 1, Step 2)
# Writes four messy export files to `Files/landing` in `lh_bronze`: members, events, registrations and dues payments.
# 
# Same code, seed and rows as Session 1. The only change: files are written through OneLake paths from the
# variable library (via `nb_common`), so this notebook does not need a default lakehouse.

# CELL ********************

%run nb_common

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 1: setup. Imports the tools and points at the landing folder (from the variable library, via nb_common).
# This notebook plays the role of the association's AMS (association management system).
# It writes four 'export' files into the Files/landing folder of your BRONZE lakehouse (lh_bronze).
import numpy as np                                                        # numpy: random numbers
import pandas as pd                                                       # pandas: small tables in memory

rng = np.random.default_rng(42)          # fixed seed: everyone gets the same data
LANDING = files_path(SETTINGS['landing_folder'])   # OneLake path, so no default lakehouse is needed


def save_csv(frame, file_name):
    """Write a pandas DataFrame as a CSV file in the landing folder."""
    try:
        notebookutils.fs.put(f'{LANDING}/{file_name}', frame.to_csv(index=False), True)   # True = overwrite
    except Exception as exc:
        logger.error('Could not write %s: %s', file_name, exc)            # log which file failed
        raise


print('Export files will be written to:', LANDING)                        # show where the files go

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: members. Builds 600 members, then makes a messy copy and saves members.csv.
N = 600                                                                   # number of members
first_names = ['Aarav', 'Priya', 'Liam', 'Olivia', 'Noah', 'Emma', 'Sofia', 'Mateo', 'Ava', 'Ethan',  # first names to pick from
               'Maya', 'Lucas', 'Isha', 'Daniel', 'Chloe', 'Rohan', 'Grace', 'Omar', 'Nina', 'Samuel']
last_names = ['Sharma', 'Patel', 'Johnson', 'Garcia', 'Smith', 'Brown', 'Khan', 'Nguyen', 'Miller', 'Davis',  # last names to pick from
              'Singh', 'Wilson', 'Lopez', 'Taylor', 'Anderson', 'Thomas', 'Moore', 'Clark', 'Lewis', 'Walker']
cities = ['Chicago', 'Austin', 'Seattle', 'Boston', 'Denver', 'Atlanta', 'Portland', 'Toronto', 'Pune', 'London']  # cities to pick from
dues_by_type = {'Student': 35, 'Professional': 150, 'Corporate': 400, 'Retired': 60}  # annual dues per membership type

members_clean = pd.DataFrame({                                            # the clean member table, one column per field
    'member_id': [f'M{i:05d}' for i in range(1, N + 1)],                  # M00001 ... M00600
    'first_name': rng.choice(first_names, N),                             # a random first name for each member
    'last_name': rng.choice(last_names, N),                               # a random last name
    'city': rng.choice(cities, N),                                        # a random city
    'join_date': pd.to_datetime('2019-01-01') + pd.to_timedelta(rng.integers(0, 2550, N), unit='D'),  # a random join date from 2019 onwards
    'membership_type': rng.choice(list(dues_by_type), N, p=[0.20, 0.55, 0.10, 0.15]),  # a random type, 55% Professional
    'status': rng.choice(['Active', 'Lapsed'], N, p=[0.80, 0.20]),        # 80% Active, 20% Lapsed
})
members_clean['email'] = (members_clean['first_name'].str.lower() + '.'   # email = first.last + member number + @example.org
                          + members_clean['last_name'].str.lower()
                          + members_clean['member_id'].str[1:] + '@example.org')

# --- now make the copy that the 'AMS' exports: messy on purpose ---
type_variants = {'Student': ['student', 'STUDENT', ' Student'],           # messy spellings for each membership type
                 'Professional': ['professional', 'PROF', 'Professional '],
                 'Corporate': ['corporate', 'CORPORATE'],
                 'Retired': ['retired', 'RETIRED']}

def mess_email(e, r):
    if r < 0.06: return None                  # missing
    if r < 0.09: return 'not-an-email'        # invalid
    if r < 0.19: return e.upper()             # shouting
    return e                                                              # otherwise keep it

def mess_date(d, r):                          # two different date formats
    return d.strftime('%d/%m/%Y') if r < 0.15 else d.strftime('%Y-%m-%d')  # about 15% get dd/mm/yyyy, the rest yyyy-mm-dd

def mess_type(t, r):
    return str(rng.choice(type_variants[t])) if r < 0.30 else t           # 30% get a messy spelling

def mess_status(s, r):
    if r < 0.10: return s.upper()                                         # UPPER
    if r < 0.20: return s.lower()                                         # lower
    return s                                                              # unchanged

def mess_name(s, r):
    if r < 0.10: return s.upper()                                         # UPPER
    if r < 0.18: return s.lower()                                         # lower
    if r < 0.26: return '  ' + s + ' '                                    # extra spaces
    return s                                                              # unchanged

raw = members_clean.copy()                                                # copy the clean table, then mess up the copy
raw['first_name'] = [mess_name(s, r) for s, r in zip(raw['first_name'], rng.random(N))]  # one random number per row decides the mess
raw['last_name'] = [mess_name(s, r) for s, r in zip(raw['last_name'], rng.random(N))]  # same for last names
raw['email'] = [mess_email(e, r) for e, r in zip(raw['email'], rng.random(N))]  # emails
raw['join_date'] = [mess_date(d, r) for d, r in zip(raw['join_date'], rng.random(N))]  # dates
raw['membership_type'] = [mess_type(t, r) for t, r in zip(raw['membership_type'], rng.random(N))]  # membership types
raw['status'] = [mess_status(s, r) for s, r in zip(raw['status'], rng.random(N))]  # status

# 12 members appear twice (exact duplicate rows)
raw = pd.concat([raw, raw.sample(12, random_state=1)], ignore_index=True)  # add 12 random rows a second time

cols = ['member_id', 'first_name', 'last_name', 'email', 'city', 'join_date', 'membership_type', 'status']  # column order of the file
save_csv(raw[cols], 'members.csv')                                        # write members.csv
print('members.csv      rows:', len(raw))                                 # show the row count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: events. Twenty events from January 2025 onwards.
topics = ['Membership Trends', 'Advocacy Day', 'Career Pathways', 'Ethics in Practice',  # event topics
          'Leadership Lab', 'Data Skills', 'Networking Night', 'Policy Update']
type_cycle = ['Webinar', 'Workshop', 'Chapter Meeting', 'Annual Conference']  # event types, in turn
price_by_type = {'Webinar': 15, 'Workshop': 75, 'Chapter Meeting': 20, 'Annual Conference': 350}  # member price per event type

event_rows = []                                                           # one dict per event
for i in range(20):                                                       # twenty events
    etype = type_cycle[i % 4]                                             # Webinar, Workshop, Chapter Meeting, Conference, repeat
    edate = pd.Timestamp('2025-01-20') + pd.Timedelta(days=33 * i)        # one event every 33 days from 20 January 2025
    if etype == 'Webinar':                                                # webinars are online
        location = 'Virtual'
    elif etype == 'Annual Conference':                                    # the conference is always in Chicago
        location = 'Chicago'
    else:
        location = str(rng.choice(cities[:8]))                            # others: a random city
    event_rows.append({                                                   # add the event
        'event_id': f'E{i + 1:03d}',                                      # E001, E002 ...
        'event_name': f'{topics[i % len(topics)]} {etype} {edate.year}',  # e.g. Data Skills Workshop 2025
        'event_type': etype,
        'event_date': edate,
        'location': location,
        'member_price': price_by_type[etype],
    })
events_clean = pd.DataFrame(event_rows)                                   # list of dicts -> table

ev_raw = events_clean.copy()                                              # messy copy
ev_raw['event_type'] = [t.lower() if r < 0.25 else t for t, r in zip(ev_raw['event_type'], rng.random(len(ev_raw)))]  # 25% of types in lower case
ev_raw['event_date'] = [mess_date(d, r) for d, r in zip(ev_raw['event_date'], rng.random(len(ev_raw)))]  # mixed date formats
ev_raw = pd.concat([ev_raw, ev_raw.sample(1, random_state=2)], ignore_index=True)   # 1 duplicate
save_csv(ev_raw, 'events.csv')                                            # write events.csv
print('events.csv       rows:', len(ev_raw))                              # show the row count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: event registrations. Members sign up for events; some sign-ups are wrong on purpose.
size_by_type = {'Webinar': (80, 140), 'Workshop': (40, 70), 'Chapter Meeting': (30, 60), 'Annual Conference': (120, 200)}  # min and max sign-ups per event type
join_lookup = members_clean.set_index('member_id')['join_date']           # member_id -> join date
reg_rows = []                                                             # one dict per registration
n = 1                                                                     # registration number counter
for ev in events_clean.itertuples():                                      # for each event
    eligible = members_clean.loc[members_clean['join_date'] <= ev.event_date, 'member_id'].to_numpy()  # only members who had joined by the event date
    k = min(int(rng.integers(*size_by_type[ev.event_type])), len(eligible))  # a random number of sign-ups for this type
    for mid in rng.choice(eligible, k, replace=False):                    # pick that many different members
        status = str(rng.choice(['Attended', 'No Show', 'Cancelled'], p=[0.70, 0.20, 0.10]))  # 70% Attended, 20% No Show, 10% Cancelled
        reg_date = ev.event_date - pd.Timedelta(days=int(rng.integers(3, 46)))  # signed up 3 to 45 days before the event
        reg_date = max(reg_date, join_lookup[mid])                        # but never before they joined
        reg_rows.append({                                                 # add the registration
            'registration_id': f'R{n:06d}',
            'member_id': str(mid),
            'event_id': ev.event_id,
            'registration_date': reg_date,
            'status': status,
            'amount_paid': 0.0 if status == 'Cancelled' else float(ev.member_price),  # cancelled = nothing paid
        })
        n += 1                                                            # next registration number
regs = pd.DataFrame(reg_rows)                                             # list -> table

def mess_reg_status(s, r):
    if s == 'Cancelled' and r < 0.30: return 'Canceled'     # US spelling
    if s == 'No Show' and r < 0.30: return 'no-show'                      # another spelling
    if r < 0.15: return s.lower()                                         # lower case
    return s                                                              # unchanged

R = len(regs)                                                             # number of registrations
regs['status'] = [mess_reg_status(s, r) for s, r in zip(regs['status'], rng.random(R))]  # messy status words
regs['registration_date'] = [mess_date(d, r) for d, r in zip(regs['registration_date'], rng.random(R))]  # mixed date formats
regs['member_id'] = [None if r < 0.005 else ('M99999' if r < 0.015 else m)  # missing / unknown member
                     for m, r in zip(regs['member_id'], rng.random(R))]
regs['event_id'] = ['E999' if r < 0.003 else e for e, r in zip(regs['event_id'], rng.random(R))]   # unknown event
regs['amount_paid'] = [-a if (r < 0.004 and a > 0) else a for a, r in zip(regs['amount_paid'], rng.random(R))]  # a few negative amounts
regs = pd.concat([regs, regs.sample(15, random_state=3)], ignore_index=True)  # 15 duplicates
save_csv(regs, 'registrations.csv')                                       # write registrations.csv
print('registrations.csv rows:', len(regs))                               # show the row count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: dues payments. Every member pays on joining and renews yearly until they lapse.
method_variants = {'Card': ['Card', 'card', 'Credit Card'], 'ACH': ['ACH', 'ach'], 'Check': ['Check', 'cheque']}  # messy spellings for each payment method
END = pd.Timestamp('2026-10-31')                                          # last possible payment date
pay_rows = []                                                             # one dict per payment
n = 1                                                                     # payment number counter
for m in members_clean.itertuples():                                      # for each member
    amount = float(dues_by_type[m.membership_type])                       # dues for their membership type
    lapse_after = None if m.status == 'Active' else int(rng.integers(1, 4))  # lapsed members stop renewing
    pay_date, ptype, count = m.join_date, 'New Join', 0                   # first payment: on the join date, type New Join
    while pay_date <= END:                                                # one payment a year until the end date
        method = str(rng.choice(['Card', 'ACH', 'Check'], p=[0.60, 0.25, 0.15]))  # 60% Card, 25% ACH, 15% Check
        pay_rows.append({'payment_id': f'P{n:06d}', 'member_id': m.member_id, 'payment_date': pay_date,  # add the payment
                         'payment_type': ptype, 'amount': amount, 'payment_method': method})
        n += 1                                                            # next payment number
        count += 1                                                        # payments made by this member so far
        if lapse_after is not None and count > lapse_after:               # a lapsed member has paid enough times ...
            break                                                         # ... so stop renewing
        pay_date = pay_date + pd.DateOffset(years=1)                      # next payment one year later
        ptype = 'Renewal'                                                 # after the first payment, the rest are renewals
pays = pd.DataFrame(pay_rows)                                             # list -> table

P = len(pays)                                                             # number of payments
pays['payment_method'] = [str(rng.choice(method_variants[x])) if r < 0.35 else x  # 35% get a messy method spelling
                          for x, r in zip(pays['payment_method'], rng.random(P))]
pays['payment_date'] = [mess_date(d, r) for d, r in zip(pays['payment_date'], rng.random(P))]  # mixed date formats
pays['member_id'] = ['M99999' if r < 0.005 else m for m, r in zip(pays['member_id'], rng.random(P))]  # a few unknown members
pays['amount'] = [None if r < 0.003 else (-a if r < 0.007 else a) for a, r in zip(pays['amount'], rng.random(P))]  # a few missing or negative amounts
pays = pd.concat([pays, pays.sample(12, random_state=4)], ignore_index=True)  # 12 duplicates
save_csv(pays, 'dues_payments.csv')                                       # write dues_payments.csv
print('dues_payments.csv rows:', len(pays))                               # show the row count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: check the landing folder.
import io                                                                 # read text as if it were a file

for entry in notebookutils.fs.ls(LANDING):                                # every entry in the landing folder
    if not entry.isDir:                                                   # files only
        print(f'{entry.name:22s} {entry.size:>9,} bytes')                 # name and size
print()                                                                   # blank line
preview = notebookutils.fs.head(f'{LANDING}/members.csv', 4000)      # first bytes of the file
print(pd.read_csv(io.StringIO(preview)).head(8).to_string(index=False))   # show the first 8 rows as a table

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
