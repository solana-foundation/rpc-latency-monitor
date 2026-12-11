import { activity, withRollups } from './rollups.js';

// Keep configuration selection independent of provider selection so every panel
// compares the same subscriptions. Resolve automatic mode on every refresh.
export const dataTypeScope = `(\${data_type:sqlstring} = '__all' OR data_type = \${data_type:sqlstring})`;
// Slot events are classified into processed (shred/execution lifecycle) vs
// finalized (Confirmed and Finalized consensus statuses) when stored.
// Keep retired all-status slot duplicates stored under finalized excluded by
// admitting finalized slot rows only for split-commitment subscriptions.
const splitSlotSubscriptions = `SELECT DISTINCT subscription_id FROM benchmark_subscription_versions
 WHERE data_type = 'slot' AND position(filters, ';slot_commitment=split') > 0`;
export const commitmentScope = `(commitment = \${commitment:sqlstring}
 AND (data_type != 'slot' OR commitment != 'finalized'
   OR subscription_id IN (${splitSlotSubscriptions})))`;
// Slots still use one physical gRPC subscription, so connection and health
// rows remain stored under commitment = 'processed' in either view.
export const connectionCommitmentScope = `((data_type = 'slot' AND commitment = 'processed')
 OR (data_type != 'slot' AND commitment = \${commitment:sqlstring}))`;
export const streamScope = `region = \${region:sqlstring} AND cloud_provider = \${cloud_provider:sqlstring}
 AND ${dataTypeScope} AND ${commitmentScope}`;
export const connectionStreamScope = `region = \${region:sqlstring} AND cloud_provider = \${cloud_provider:sqlstring}
 AND ${dataTypeScope} AND ${connectionCommitmentScope}`;

// Connection history covers an outage even when no event was delivered in range.
// Match the downtime query's lookback, and never select a future configuration.
export function connectionActivity(filter: string): string {
  return `SELECT region, cloud_provider, data_type, subscription_id, provider, event_utc AS last_seen
 FROM benchmark_connection_events WHERE ${filter}
 AND event_utc >= $__fromTime_ms - INTERVAL 1 DAY AND event_utc <= $__toTime_ms`;
}

// Prefer observed events, keeping the measurement configuration unchanged. Only
// a stream without observations falls back to its latest connection history.
export function latestWithConnections(observed: string, filter: string, keys = 'data_type'): string {
  return `SELECT ${keys},
 argMax(subscription_id, tuple(observed, last_seen, subscription_id)) AS subscription_id
 FROM (SELECT ${keys}, subscription_id, last_seen, toUInt8(1) AS observed FROM (${observed})
 UNION ALL SELECT ${keys}, subscription_id, last_seen, toUInt8(0) AS observed
 FROM (${connectionActivity(filter)})) GROUP BY ${keys}`;
}

// Observations come from committed summaries plus raw rows for unsummarized minutes.
const observed = activity(streamScope);
const latestSubscriptions = latestWithConnections(observed, connectionStreamScope);

const subscriptionSelection = `(
   ((\${data_type:sqlstring} = '__all' OR \${subscription_id:sqlstring} = '__latest')
     AND (data_type, subscription_id) IN (${latestSubscriptions}))
   OR (\${data_type:sqlstring} != '__all' AND \${subscription_id:sqlstring} != '__latest'
     AND subscription_id = \${subscription_id:sqlstring})
 )`;

export const subscriptionScope = `${streamScope}
 AND ${subscriptionSelection}`;
export const connectionSubscriptionScope = `${connectionStreamScope}
 AND ${subscriptionSelection}`;

const configurations = `WITH observed AS (
 SELECT subscription_id, data_type, min(first_seen) AS first_seen, max(last_seen) AS last_seen
 FROM (${observed}) GROUP BY subscription_id, data_type
), metadata AS (
 SELECT subscription_id, argMax(filters, registered_utc) AS filters
 FROM benchmark_subscription_versions
 WHERE ${dataTypeScope} AND ${commitmentScope}
 GROUP BY subscription_id
), configurations AS (
 SELECT observed.*, metadata.filters AS filters,
 extractAll(metadata.filters, '"([^"]+)"') AS addresses,
 extract(metadata.filters, ';window=([^;]+)') AS window_setting,
 replaceAll(replaceRegexpAll(extract(metadata.filters, ';providers=([^;]+)'), '@[0-9a-f]+', ''), ',', ', ') AS provider_names,
 concat(multiIf(empty(metadata.filters), concat('Configuration ', substring(observed.subscription_id, 1, 8)),
   observed.data_type = 'slot', if(position(metadata.filters, ';slot_commitment=split') > 0,
     if(\${commitment:sqlstring} = 'finalized', 'Slot updates (confirmed & finalized)', 'Slot updates (processed lifecycle)'),
     'Slot updates (all statuses)'),
   concat(if(observed.data_type = 'account', 'Account owner: ', 'Transactions include: '),
     if(empty(addresses), 'all', arrayStringConcat(arrayMap(address ->
       concat(substring(address, 1, 6), '…', substring(address, -4)), arraySlice(addresses, 1, 3)), ', ')),
     if(length(addresses) > 3, concat(' +', toString(length(addresses) - 3), ' more'), ''))),
   if(observed.data_type = 'account' AND position(metadata.filters, ';account_key=slot,pubkey,txn_signature') > 0,
     ' · per transaction', ''),
   if(window_setting = '', '', concat(' · window ', window_setting)),
   if(provider_names = '', '', concat(' · ', provider_names)))
 AS configuration
 FROM observed LEFT JOIN metadata ON observed.subscription_id = metadata.subscription_id
)`;

// A historical ID selects one stream. In All mode only the static automatic
// option is offered, and stale bookmarked IDs are ignored by subscriptionScope.
export const subscriptionOptions = withRollups(configurations + `
 SELECT subscription_id AS value,
 concat(configuration, ' · ', formatDateTime(last_seen, '%Y-%m-%d %H:%i:%S'), ' UTC') AS label
 FROM configurations WHERE \${data_type:sqlstring} != '__all'
 ORDER BY last_seen DESC, subscription_id DESC`);

export const subscriptionDetails = withRollups(configurations + `
 SELECT data_type AS stream, configuration, first_seen, last_seen, filters, subscription_id
 FROM configurations ORDER BY data_type, last_seen DESC, subscription_id DESC`);

// Providers with observations or connection history for the selected streams.
export const providerOptions = withRollups(`SELECT DISTINCT provider FROM (
 SELECT provider FROM (${observed})
 UNION ALL SELECT provider FROM (${connectionActivity(connectionStreamScope)})
) ORDER BY provider`);
