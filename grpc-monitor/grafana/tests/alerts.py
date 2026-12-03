"""Alert rule SQL against a small fleet: a live box, a dark box and a retired one.

Run with: python3 grafana/tests/alerts.py (needs dashboard dependencies and the
clickhouse CLI). The rules use now(), so fixture times are minutes before now.
"""
import json

from common import ROOT, SCHEMA, clickhouse_local, migration_ddl, tsx

ALERTS = tsx("""
import * as alerts from './grafana/alerts.ts';
console.log(JSON.stringify({ ...alerts }));
""")
TABLES = SCHEMA + ''.join(sql + ';\n' for sql in migration_ddl('benchmark_measurement_health', 'Memory'))


def ago(minutes):
    return f'now() - INTERVAL {minutes} MINUTE'


def minute(region, minutes, revision=1, expected=0, incomplete=0):
    return f"('{region}','metal',{ago(minutes)},{revision},{expected},{incomplete})"


def healthy(region, subscription, provider, minutes, data_type='transaction'):
    return (f"('{region}','metal','{subscription}','{provider}','{data_type}','processed',"
            f"{ago(minutes + 1)},{ago(minutes)},'healthy','certified interval')")


def connection(region, subscription, provider, minutes, connected, reason='', data_type='transaction'):
    return (f"('{region}','metal','{subscription}','{data_type}','processed','{provider}',"
            f"{ago(minutes)},{str(connected).lower()},'{reason}')")


minutes = [
    minute('FRA', 1),
    minute('AMS', 120),
    minute('retired', 8 * 24 * 60),
    # Incomplete: rows announced but missing, and a restart with unacknowledged rows.
    minute('FRA', 10, revision=3, expected=5),
    minute('FRA', 20, incomplete=1),
    # Complete once its two inserts are summed; not settled yet; too old to alert.
    minute('FRA', 30, revision=2, expected=5), minute('FRA', 30, revision=3),
    minute('FRA', 2, revision=0, expected=5),
    minute('FRA', 120, incomplete=1),
]
health = [
    healthy('FRA', 'tx-new', 'steady', 1),
    # Dropped by the provider half an hour ago and still refusing reconnects.
    healthy('FRA', 'tx-new', 'down', 30),
    # Connected throughout, but one of its two streams stopped certifying.
    healthy('FRA', 'tx-new', 'stalled', 1), healthy('FRA', 'ac-new', 'stalled', 20, data_type='account'),
    # Dropped by the subscriber's own backlog: not the provider's outage.
    healthy('FRA', 'tx-new', 'backlog', 25),
    # A provider of the stream's previous configuration is no longer expected.
    healthy('FRA', 'tx-old', 'removed', 300),
    healthy('AMS', 'tx-new', 'steady', 121),
    # Unknown markers for all providers certify nothing and name no provider.
    "('FRA','metal','tx-new',NULL,'transaction','processed',now(),NULL,'unknown','reference stale')",
]
connections = [
    connection('FRA', 'tx-new', 'steady', 600, True),
    connection('FRA', 'tx-new', 'down', 29, False, 'connection failed'),
    connection('FRA', 'tx-new', 'down', 2, False, 'connection failed'),
    connection('FRA', 'tx-new', 'stalled', 600, True),
    connection('FRA', 'ac-new', 'stalled', 600, True, data_type='account'),
    connection('FRA', 'tx-new', 'backlog', 24, False, 'arrival queue full'),
    connection('FRA', 'tx-old', 'removed', 299, False, 'connection failed'),
    # Just connected under the new configuration, not certified yet.
    connection('FRA', 'tx-new', 'starting', 3, True),
    connection('AMS', 'tx-new', 'steady', 120, False, 'connection failed'),
]
SETUP = (TABLES
         + 'INSERT INTO benchmark_dirty_minutes VALUES ' + ','.join(minutes) + ';\n'
         + 'INSERT INTO benchmark_measurement_health VALUES ' + ','.join(health) + ';\n'
         + 'INSERT INTO benchmark_connection_events VALUES ' + ','.join(connections) + ';\n')


def values(key, label):
    rows = clickhouse_local(SETUP + ALERTS[key])
    assert all(len(row) == (3 if label == 'region' else 4) for row in rows), rows
    return {row[label]: next(v for k, v in row.items() if k.endswith('_minutes')) for row in rows}


def near(actual, expected):
    """Fixture times are relative to an earlier now(); minute markers are whole minutes."""
    return expected <= actual < expected + 1.5


silence = values('boxSilence', 'region')
assert set(silence) == {'FRA', 'AMS'}, silence
assert silence['FRA'] < 2 and near(silence['AMS'], 120), silence

# Streams on the dark box and under replaced configurations are left out.
dark = values('providerDark', 'provider')
unknown = values('coverageUnknown', 'provider')
providers = {'steady', 'down', 'stalled', 'backlog', 'starting'}
assert set(dark) == providers and set(unknown) == providers, (dark, unknown)
assert near(dark.pop('down'), 30) and set(dark.values()) == {0}, dark
assert unknown['steady'] < 2 and unknown['down'] == 0, unknown
assert near(unknown['stalled'], 20) and near(unknown['backlog'], 25) and near(unknown['starting'], 3), unknown

assert values('incompleteMinutes', 'region') == {'FRA': 2}

# The committed rule group is what the deploy pushes.
group = json.loads((ROOT / 'grafana/solana-streaming-alerts.json').read_text())
assert group == ALERTS['alertGroup']
uids = [rule['uid'] for rule in group['rules']]
assert len(set(uids)) == len(uids) == 4, uids
for rule in group['rules']:
    sql = rule['data'][0]['model']['rawSql']
    assert '$' not in sql and 'benchmark_event_lags' not in sql, rule['uid']
    assert rule['annotations']['runbook_url'].startswith('https://www.notion.so/'), rule['uid']
print('alert rules ok')
