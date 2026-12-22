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
import numpy as np
import pandas as pd

rng = np.random.default_rng(42)          # fixed seed: everyone gets the same data
LANDING = files_path(SETTINGS['landing_folder'])   # OneLake path, so no default lakehouse is needed


def save_csv(frame, file_name):
    """Write a pandas DataFrame as a CSV file in the landing folder."""
    try:
        notebookutils.fs.put(f'{LANDING}/{file_name}', frame.to_csv(index=False), True)   # True = overwrite
    except Exception as exc:
        logger.error('Could not write %s: %s', file_name, exc)
        raise


print('Export files will be written to:', LANDING)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: members. Builds 600 members, then makes a messy copy and saves members.csv.
N = 600
first_names = ['Aarav', 'Priya', 'Liam', 'Olivia', 'Noah', 'Emma', 'Sofia', 'Mateo', 'Ava', 'Ethan',
               'Maya', 'Lucas', 'Isha', 'Daniel', 'Chloe', 'Rohan', 'Grace', 'Omar', 'Nina', 'Samuel']
last_names = ['Sharma', 'Patel', 'Johnson', 'Garcia', 'Smith', 'Brown', 'Khan', 'Nguyen', 'Miller', 'Davis',
              'Singh', 'Wilson', 'Lopez', 'Taylor', 'Anderson', 'Thomas', 'Moore', 'Clark', 'Lewis', 'Walker']
cities = ['Chicago', 'Austin', 'Seattle', 'Boston', 'Denver', 'Atlanta', 'Portland', 'Toronto', 'Pune', 'London']
dues_by_type = {'Student': 35, 'Professional': 150, 'Corporate': 400, 'Retired': 60}

members_clean = pd.DataFrame({
    'member_id': [f'M{i:05d}' for i in range(1, N + 1)],
    'first_name': rng.choice(first_names, N),
    'last_name': rng.choice(last_names, N),
    'city': rng.choice(cities, N),
    'join_date': pd.to_datetime('2019-01-01') + pd.to_timedelta(rng.integers(0, 2550, N), unit='D'),
    'membership_type': rng.choice(list(dues_by_type), N, p=[0.20, 0.55, 0.10, 0.15]),
    'status': rng.choice(['Active', 'Lapsed'], N, p=[0.80, 0.20]),
})
members_clean['email'] = (members_clean['first_name'].str.lower() + '.'
                          + members_clean['last_name'].str.lower()
                          + members_clean['member_id'].str[1:] + '@example.org')

# --- now make the copy that the 'AMS' exports: messy on purpose ---
type_variants = {'Student': ['student', 'STUDENT', ' Student'],
                 'Professional': ['professional', 'PROF', 'Professional '],
                 'Corporate': ['corporate', 'CORPORATE'],
                 'Retired': ['retired', 'RETIRED']}

def mess_email(e, r):
    if r < 0.06: return None                  # missing
    if r < 0.09: return 'not-an-email'        # invalid
    if r < 0.19: return e.upper()             # shouting
    return e

def mess_date(d, r):                          # two different date formats
    return d.strftime('%d/%m/%Y') if r < 0.15 else d.strftime('%Y-%m-%d')

def mess_type(t, r):
    return str(rng.choice(type_variants[t])) if r < 0.30 else t

def mess_status(s, r):
    if r < 0.10: return s.upper()
    if r < 0.20: return s.lower()
    return s

def mess_name(s, r):
    if r < 0.10: return s.upper()
    if r < 0.18: return s.lower()
    if r < 0.26: return '  ' + s + ' '
    return s

raw = members_clean.copy()
raw['first_name'] = [mess_name(s, r) for s, r in zip(raw['first_name'], rng.random(N))]
raw['last_name'] = [mess_name(s, r) for s, r in zip(raw['last_name'], rng.random(N))]
raw['email'] = [mess_email(e, r) for e, r in zip(raw['email'], rng.random(N))]
raw['join_date'] = [mess_date(d, r) for d, r in zip(raw['join_date'], rng.random(N))]
raw['membership_type'] = [mess_type(t, r) for t, r in zip(raw['membership_type'], rng.random(N))]
raw['status'] = [mess_status(s, r) for s, r in zip(raw['status'], rng.random(N))]

# 12 members appear twice (exact duplicate rows)
raw = pd.concat([raw, raw.sample(12, random_state=1)], ignore_index=True)

cols = ['member_id', 'first_name', 'last_name', 'email', 'city', 'join_date', 'membership_type', 'status']
save_csv(raw[cols], 'members.csv')
print('members.csv      rows:', len(raw))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: events. Twenty events from January 2025 onwards.
topics = ['Membership Trends', 'Advocacy Day', 'Career Pathways', 'Ethics in Practice',
          'Leadership Lab', 'Data Skills', 'Networking Night', 'Policy Update']
type_cycle = ['Webinar', 'Workshop', 'Chapter Meeting', 'Annual Conference']
price_by_type = {'Webinar': 15, 'Workshop': 75, 'Chapter Meeting': 20, 'Annual Conference': 350}

event_rows = []
for i in range(20):
    etype = type_cycle[i % 4]
    edate = pd.Timestamp('2025-01-20') + pd.Timedelta(days=33 * i)
    if etype == 'Webinar':
        location = 'Virtual'
    elif etype == 'Annual Conference':
        location = 'Chicago'
    else:
        location = str(rng.choice(cities[:8]))
    event_rows.append({
        'event_id': f'E{i + 1:03d}',
        'event_name': f'{topics[i % len(topics)]} {etype} {edate.year}',
        'event_type': etype,
        'event_date': edate,
        'location': location,
        'member_price': price_by_type[etype],
    })
events_clean = pd.DataFrame(event_rows)

ev_raw = events_clean.copy()
ev_raw['event_type'] = [t.lower() if r < 0.25 else t for t, r in zip(ev_raw['event_type'], rng.random(len(ev_raw)))]
ev_raw['event_date'] = [mess_date(d, r) for d, r in zip(ev_raw['event_date'], rng.random(len(ev_raw)))]
ev_raw = pd.concat([ev_raw, ev_raw.sample(1, random_state=2)], ignore_index=True)   # 1 duplicate
save_csv(ev_raw, 'events.csv')
print('events.csv       rows:', len(ev_raw))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: event registrations. Members sign up for events; some sign-ups are wrong on purpose.
size_by_type = {'Webinar': (80, 140), 'Workshop': (40, 70), 'Chapter Meeting': (30, 60), 'Annual Conference': (120, 200)}
join_lookup = members_clean.set_index('member_id')['join_date']
reg_rows = []
n = 1
for ev in events_clean.itertuples():
    eligible = members_clean.loc[members_clean['join_date'] <= ev.event_date, 'member_id'].to_numpy()
    k = min(int(rng.integers(*size_by_type[ev.event_type])), len(eligible))
    for mid in rng.choice(eligible, k, replace=False):
        status = str(rng.choice(['Attended', 'No Show', 'Cancelled'], p=[0.70, 0.20, 0.10]))
        reg_date = ev.event_date - pd.Timedelta(days=int(rng.integers(3, 46)))
        reg_date = max(reg_date, join_lookup[mid])
        reg_rows.append({
            'registration_id': f'R{n:06d}',
            'member_id': str(mid),
            'event_id': ev.event_id,
            'registration_date': reg_date,
            'status': status,
            'amount_paid': 0.0 if status == 'Cancelled' else float(ev.member_price),
        })
        n += 1
regs = pd.DataFrame(reg_rows)

def mess_reg_status(s, r):
    if s == 'Cancelled' and r < 0.30: return 'Canceled'     # US spelling
    if s == 'No Show' and r < 0.30: return 'no-show'
    if r < 0.15: return s.lower()
    return s

R = len(regs)
regs['status'] = [mess_reg_status(s, r) for s, r in zip(regs['status'], rng.random(R))]
regs['registration_date'] = [mess_date(d, r) for d, r in zip(regs['registration_date'], rng.random(R))]
regs['member_id'] = [None if r < 0.005 else ('M99999' if r < 0.015 else m)  # missing / unknown member
                     for m, r in zip(regs['member_id'], rng.random(R))]
regs['event_id'] = ['E999' if r < 0.003 else e for e, r in zip(regs['event_id'], rng.random(R))]   # unknown event
regs['amount_paid'] = [-a if (r < 0.004 and a > 0) else a for a, r in zip(regs['amount_paid'], rng.random(R))]
regs = pd.concat([regs, regs.sample(15, random_state=3)], ignore_index=True)  # 15 duplicates
save_csv(regs, 'registrations.csv')
print('registrations.csv rows:', len(regs))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: dues payments. Every member pays on joining and renews yearly until they lapse.
method_variants = {'Card': ['Card', 'card', 'Credit Card'], 'ACH': ['ACH', 'ach'], 'Check': ['Check', 'cheque']}
END = pd.Timestamp('2026-10-31')
pay_rows = []
n = 1
for m in members_clean.itertuples():
    amount = float(dues_by_type[m.membership_type])
    lapse_after = None if m.status == 'Active' else int(rng.integers(1, 4))  # lapsed members stop renewing
    pay_date, ptype, count = m.join_date, 'New Join', 0
    while pay_date <= END:
        method = str(rng.choice(['Card', 'ACH', 'Check'], p=[0.60, 0.25, 0.15]))
        pay_rows.append({'payment_id': f'P{n:06d}', 'member_id': m.member_id, 'payment_date': pay_date,
                         'payment_type': ptype, 'amount': amount, 'payment_method': method})
        n += 1
        count += 1
        if lapse_after is not None and count > lapse_after:
            break
        pay_date = pay_date + pd.DateOffset(years=1)
        ptype = 'Renewal'
pays = pd.DataFrame(pay_rows)

P = len(pays)
pays['payment_method'] = [str(rng.choice(method_variants[x])) if r < 0.35 else x
                          for x, r in zip(pays['payment_method'], rng.random(P))]
pays['payment_date'] = [mess_date(d, r) for d, r in zip(pays['payment_date'], rng.random(P))]
pays['member_id'] = ['M99999' if r < 0.005 else m for m, r in zip(pays['member_id'], rng.random(P))]
pays['amount'] = [None if r < 0.003 else (-a if r < 0.007 else a) for a, r in zip(pays['amount'], rng.random(P))]
pays = pd.concat([pays, pays.sample(12, random_state=4)], ignore_index=True)  # 12 duplicates
save_csv(pays, 'dues_payments.csv')
print('dues_payments.csv rows:', len(pays))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: check the landing folder.
import io

for entry in notebookutils.fs.ls(LANDING):
    if not entry.isDir:
        print(f'{entry.name:22s} {entry.size:>9,} bytes')
print()
preview = notebookutils.fs.head(f'{LANDING}/members.csv', 4000)      # first bytes of the file
print(pd.read_csv(io.StringIO(preview)).head(8).to_string(index=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
