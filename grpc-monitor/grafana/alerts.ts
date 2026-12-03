import { datasource } from './clickhouse.js';
import { localDisconnects } from './queries.js';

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
// Streams are judged on the last day of connection and coverage history.
const STREAM_HOURS = 24;
// Incomplete minutes alert while they are this recent. The marker itself is
// permanent; the alert is a notice, not a state.
const INCOMPLETE_HOURS = 1;
// A minute's intent marker is acknowledged before its rows are inserted, so
// expected > revision is normal until the writer's last batch for it lands.
const SETTLE_MINUTES = 5;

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
 GROUP BY region, cloud_provider`;

export const boxSilence = `SELECT region, cloud_provider, dateDiff('second', seen, now()) / 60 AS silent_minutes
FROM (${boxWrites})
ORDER BY region, cloud_provider`;

// Minutes since each provider's stalest stream was last certified healthy, on
// boxes that are writing, under each stream's latest configuration. A stream
// counts from its first sighting until it is certified, so a new configuration
// is not stale on arrival. `providerDown` selects the streams whose latest
// connection event is a disconnect or failed reconnect that the provider caused;
// the rest are connected (or dropped by the subscriber's own backlog) but not
// certified. Every provider has a row in both, with 0 when no stream qualifies.
function staleCoverage(providerDown: boolean): string {
  return `WITH observed AS (
  SELECT region, cloud_provider, subscription_id, ifNull(provider, '') AS stream_provider, data_type, commitment,
         ifNull(interval_end, interval_start) AS at, 1 AS healthy, 0 AS event, 0 AS down
  FROM benchmark_measurement_health
  WHERE status = 'healthy' AND interval_start > now() - INTERVAL ${STREAM_HOURS} HOUR
  UNION ALL
  SELECT region, cloud_provider, subscription_id, provider AS stream_provider, data_type, commitment,
         event_utc AS at, 0 AS healthy, 1 AS event, NOT connected AND reason NOT IN ${localDisconnects} AS down
  FROM benchmark_connection_events
  WHERE event_utc > now() - INTERVAL ${STREAM_HOURS} HOUR),
 streams AS (
  SELECT region, cloud_provider, subscription_id, stream_provider, data_type, commitment,
         max(at) AS last_at,
         greatest(maxIf(at, healthy = 1), min(at)) AS covered_at,
         argMaxIf(down, at, event = 1) AS provider_down
  FROM observed WHERE stream_provider != ''
  GROUP BY region, cloud_provider, subscription_id, stream_provider, data_type, commitment)
SELECT region, cloud_provider, stream_provider AS provider,
       maxIf(dateDiff('second', covered_at, now()), provider_down = ${providerDown ? 1 : 0}) / 60 AS stale_minutes
FROM streams
WHERE (region, cloud_provider, data_type, commitment, subscription_id) IN (
   SELECT region, cloud_provider, data_type, commitment, argMax(subscription_id, last_at) FROM streams
   GROUP BY region, cloud_provider, data_type, commitment)
  AND (region, cloud_provider) IN (
   SELECT region, cloud_provider FROM (${boxWrites}) WHERE seen > now() - INTERVAL ${SILENT_MINUTES} MINUTE)
GROUP BY region, cloud_provider, provider
ORDER BY region, cloud_provider, provider`;
}
export const providerDark = staleCoverage(true);
export const coverageUnknown = staleCoverage(false);

// The dashboards' definition of an incomplete minute (rollups.ts), per box.
export const incompleteMinutes = `SELECT region, cloud_provider, toFloat64(countIf(bad)) AS incomplete_minutes
FROM (
  SELECT region, cloud_provider, bucket, sum(expected) > sum(revision) OR sum(incomplete) > 0 AS bad
  FROM benchmark_dirty_minutes
  WHERE bucket > now() - INTERVAL ${INCOMPLETE_HOURS} HOUR AND bucket < now() - INTERVAL ${SETTLE_MINUTES} MINUTE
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
      uid: 'grpc-bench-provider-dark',
      title: 'gRPC provider dark (disconnected, no healthy coverage)',
      sql: providerDark,
      above: SILENT_MINUTES,
      for: '5m',
      summary: `{{ $labels.provider }} gRPC streams are down from ${where}`,
      description: `At least one {{ $labels.provider }} stream on ${where} has had no certified-healthy interval for {{ printf "%.0f" $values.A.Value }} minutes, and its latest connection event is a disconnect or failed reconnect on the provider's side. The same provider firing in many regions is a provider-wide outage or a bad credential.`,
      runbook: 'https://www.notion.so/42bd36dad52d8190b1c4ee5813ba6c07',
    }),
    rule({
      uid: 'grpc-bench-coverage-unknown',
      title: 'gRPC benchmark coverage unknown (connected, not certified healthy)',
      sql: coverageUnknown,
      above: SILENT_MINUTES,
      for: '5m',
      summary: `{{ $labels.provider }} coverage is unknown on ${where}`,
      description: `At least one {{ $labels.provider }} stream on ${where} has had no certified-healthy interval for {{ printf "%.0f" $values.A.Value }} minutes although the provider did not drop it. Those windows count in no published number. Every provider on a box points at the box (reference RPC, backlog, storage); one provider points at that provider's stream.`,
      runbook: 'https://www.notion.so/42bd36dad52d81cf9432d0c0e0cd28cf',
    }),
    rule({
      uid: 'grpc-bench-incomplete-minutes',
      title: 'gRPC benchmark minutes incomplete (benchmark_dirty_minutes)',
      sql: incompleteMinutes,
      above: 0,
      for: '1m',
      summary: `gRPC benchmark lost data on ${where}`,
      description: `${where} has {{ printf "%.0f" $values.A.Value }} incomplete minute(s) in the last ${INCOMPLETE_HOURS === 1 ? 'hour' : `${INCOMPLETE_HOURS} hours`}: rows the writer announced never arrived, or the subscriber restarted with unacknowledged rows. Those minutes stay excluded from results; this alert resolves once they are older than that, without anything having been repaired.`,
      runbook: 'https://www.notion.so/42bd36dad52d81cb934ff3ceb143f016',
    }),
  ],
};
