export const dashboardFiles = ['./solana-streaming-benchmark.json', './solana-streaming-head-to-head.json', './solana-streaming-overview.json'] as const;
// Dashboards whose top-level rows the deploy turns into tabs (v2 layouts only).
export const tabbedDashboards = new Set(['solana-streaming-overview']);
// The alert rule group the deploy pushes to the dashboards' folder.
export const alertsFile = './solana-streaming-alerts.json';
