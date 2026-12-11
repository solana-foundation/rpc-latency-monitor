import { datasource } from './clickhouse.js';

// Grafana-managed alert rules for the benchmark's own health. They read the
// same ClickHouse datasource as the dashboards, and the deploy pushes them to
// the dashboards' folder, whose notification route (alerts-route.json) posts to
// Slack. Each query returns one row per entity (string columns become labels,
// the single number is the value), including healthy ones with a value under
// the threshold: an instance that only disappeared would linger until Grafana
// expires it instead of resolving.
//
// Rules are evaluated on a schedule, not over a dashboard range, so the SQL
// uses now() and no Grafana time macros. None of it reads raw event rows.

// A box that wrote at any point in ROSTER_DAYS is expected to keep writing.
const ROSTER_DAYS = 7;
// A rollout stops the unit (TimeoutStopSec=240) and rebuilds on the host, so
// silence and missing coverage only count after SILENT_MINUTES, plus `for`.
const SILENT_MINUTES = 10;
// A provider certified healthy at any point in PROVIDER_HOURS is expected to
// stay certified.
const PROVIDER_HOURS = 24;
// Incomplete minutes alert while they are this recent. The marker itself is
// permanent; the alert is a notice, not a state.
const INCOMPLETE_HOURS = 1;
// A minute's intent marker is acknowledged before its rows are inserted, so
// expected > revision is normal until the writer's last batch for it lands.
const SETTLE_MINUTES = 5;
// A failed insert restarts the subscriber and costs a minute or two; boxes far
// from ClickHouse do that several times a day. Only a run of them alerts.
const INCOMPLETE_LIMIT = 10;
// Providers taken out of the fleet. Their boxes stop writing for good, so they
// leave the roster at once instead of alerting as dark for ROSTER_DAYS.
// Latitude: hosts treated as compromised and decommissioned (2026-12-08).
const RETIRED_PROVIDERS = ['latitude'];
const active = `cloud_provider NOT IN (${RETIRED_PROVIDERS.map((p) => `'${p}'`).join(', ')})`;

// The latest write of each box, to any table it owns. Minute markers span the
// whole roster; the other two tables only matter when they are newer.
const boxWrites = `SELECT region, cloud_provider, max(seen) AS seen FROM (
  SELECT region, cloud_provider, toDateTime(max(bucket), 'UTC') AS seen FROM benchmark_dirty_minutes
  WHERE bucket > now() - INTERVAL ${ROSTER_DAYS} DAY GROUP BY region, cloud_provider
  UNION ALL
  SELECT region, cloud_provider, toDateTime(max(event_utc), 'UTC') AS seen FROM benchmark_connection_events
  WHERE event_utc > now() - INTERVAL 1 HOUR GROUP BY region, cloud_provider
  UNION ALL
  SELECT region, cloud_provider, toDateTime(max(interval_start), 'UTC') AS seen FROM benchmark_measurement_health
  WHERE interval_start > now() - INTERVAL 1 HOUR GROUP BY region, cloud_provider)
 WHERE ${active}
 GROUP BY region, cloud_provider`;

export const boxSilence = `SELECT region, cloud_provider, dateDiff('second', seen, now()) / 60 AS silent_minutes
FROM (${boxWrites})
ORDER BY region, cloud_provider`;

// Minutes since each provider's stalest stream was last certified healthy, on
// boxes that are writing. Whether the provider dropped the stream or it is
// connected but not certified is in benchmark_connection_events, for the
// responder to read. A provider that never certified has no row here, and one
// removed from the configuration keeps its row for PROVIDER_HOURS.
export const providerStale = `SELECT region, cloud_provider, provider, max(stale) / 60 AS stale_minutes
FROM (
  SELECT region, cloud_provider, provider, data_type, commitment,
         dateDiff('second', max(ifNull(interval_end, interval_start)), now()) AS stale
  FROM benchmark_measurement_health
  WHERE status = 'healthy' AND provider IS NOT NULL AND interval_start > now() - INTERVAL ${PROVIDER_HOURS} HOUR
  GROUP BY region, cloud_provider, provider, data_type, commitment)
WHERE (region, cloud_provider) IN (
   SELECT region, cloud_provider FROM (${boxWrites}) WHERE seen > now() - INTERVAL ${SILENT_MINUTES} MINUTE)
GROUP BY region, cloud_provider, provider
ORDER BY region, cloud_provider, provider`;

// The dashboards' definition of an incomplete minute (rollups.ts), per box.
export const incompleteMinutes = `SELECT region, cloud_provider, toFloat64(countIf(bad)) AS incomplete_minutes
FROM (
  SELECT region, cloud_provider, bucket, sum(expected) > sum(revision) OR sum(incomplete) > 0 AS bad
  FROM benchmark_dirty_minutes
  WHERE bucket > now() - INTERVAL ${INCOMPLETE_HOURS} HOUR AND bucket < now() - INTERVAL ${SETTLE_MINUTES} MINUTE
    AND ${active}
  GROUP BY region, cloud_provider, bucket)
GROUP BY region, cloud_provider
ORDER BY region, cloud_provider`;

interface Alert {
  uid: string;
  title: string;
  sql: string;
  // Fires while the query's value is above this.
  above: number;
  for: string;
  summary: string;
  description: string;
  runbook: string;
  // Only the box rule reports an empty result or a failed query: with the whole
  // fleet silent or the datasource broken, the other rules have nothing to say.
  watchesDatasource?: boolean;
}

const expression = { type: '__expr__', uid: '__expr__' };
function rule(alert: Alert) {
  return {
    uid: alert.uid,
    title: alert.title,
    condition: 'C',
    for: alert.for,
    noDataState: alert.watchesDatasource ? 'Alerting' : 'OK',
    execErrState: alert.watchesDatasource ? 'Error' : 'OK',
    labels: { severity: 'warning', service: 'grpc-streaming-benchmark' },
    annotations: {
      summary: alert.summary,
      description: alert.description,
      runbook_url: alert.runbook,
    },
    data: [
      {
        refId: 'A',
        relativeTimeRange: { from: 600, to: 0 },
        datasourceUid: datasource.uid,
        model: { refId: 'A', datasource, queryType: 'sql', editorType: 'sql', rawSql: alert.sql, format: 1 },
      },
      {
        refId: 'C',
        datasourceUid: expression.uid,
        model: {
          refId: 'C',
          type: 'threshold',
          datasource: expression,
          expression: 'A',
          conditions: [{ evaluator: { type: 'gt', params: [alert.above] } }],
        },
      },
    ],
  };
}

const where = '{{ $labels.region }} ({{ $labels.cloud_provider }})';
// The body of Grafana's provisioning API for one rule group, evaluated every
// minute. The deploy replaces the group: a rule removed here is removed in Grafana.
export const alertGroup = {
  title: 'grpc-streaming-benchmark',
  interval: 60,
  rules: [
    rule({
      uid: 'grpc-bench-box-dark',
      title: 'gRPC benchmark box dark (stopped writing to ClickHouse)',
      sql: boxSilence,
      above: SILENT_MINUTES,
      for: '5m',
      watchesDatasource: true,
      summary: `gRPC benchmark box ${where} stopped writing`,
      description: `${where} wrote benchmark data in the last ${ROSTER_DAYS} days but nothing for {{ printf "%.0f" $values.A.Value }} minutes: no minute marker, connection event or health row. Its coverage is unknown for the whole gap. Without labels, the query returned no boxes at all: the whole fleet is silent or the datasource is broken.`,
      runbook: 'https://www.notion.so/42bd36dad52d8139a89dc89194e3fe1f',
    }),
    rule({
      uid: 'grpc-bench-provider-unhealthy',
      title: 'gRPC provider not certified healthy (dark or coverage unknown)',
      sql: providerStale,
      above: SILENT_MINUTES,
      for: '5m',
      summary: `{{ $labels.provider }} is not certified healthy on ${where}`,
      description: `At least one {{ $labels.provider }} stream on ${where} has had no certified-healthy interval for {{ printf "%.0f" $values.A.Value }} minutes. Those windows count in no published number. The provider dropped the stream, or it is connected but not certified: benchmark_connection_events tells which. The same provider in many regions is a provider-wide outage or a bad credential; every provider on a box points at the box (reference RPC, backlog, storage).`,
      runbook: 'https://www.notion.so/42bd36dad52d8190b1c4ee5813ba6c07',
    }),
    rule({
      uid: 'grpc-bench-incomplete-minutes',
      title: 'gRPC benchmark minutes incomplete (benchmark_dirty_minutes)',
      sql: incompleteMinutes,
      above: INCOMPLETE_LIMIT,
      for: '1m',
      summary: `gRPC benchmark lost data on ${where}`,
      description: `${where} has {{ printf "%.0f" $values.A.Value }} incomplete minute(s) in the last ${INCOMPLETE_HOURS === 1 ? 'hour' : `${INCOMPLETE_HOURS} hours`}: rows the writer announced never arrived, or the subscriber restarted with unacknowledged rows. Those minutes stay excluded from results; this alert resolves once they are older than that, without anything having been repaired.`,
      runbook: 'https://www.notion.so/42bd36dad52d81cb934ff3ceb143f016',
    }),
  ],
};
