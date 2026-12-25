<h1 align="center">rpc-latency-monitor</h1>

<p align="center">
  <strong>Neutral, read-only latency monitoring for Solana RPC providers.</strong>
</p>

<p align="center">
  <a href="https://github.com/solana-foundation/rpc-latency-monitor/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/solana-foundation/rpc-latency-monitor/actions/workflows/ci.yml/badge.svg"></a>
  <a href="../LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
  <img alt="Rust" src="https://img.shields.io/badge/rust-stable-orange.svg">
</p>

---

`rpc-latency-monitor` continuously probes Solana RPC providers from multiple regions, times every
request, and publishes the results as Prometheus metrics rendered in Grafana. It is the measurement
backbone of the Solana Foundation's **VIP Trading Program**: a way to benchmark provider read
performance neutrally and transparently, rather than relying on numbers self-reported by any single
provider.

## What & Why

The Foundation acts as an **independent measurement party**. We do not run RPC infrastructure
ourselves; we measure it. Every provider is probed the same way, from the same vantage points, with
the same checks, and the methodology is open for anyone to inspect.

For each configured provider, the monitor runs a set of read RPC checks on independent loops, times
each request, and records:

| Metric | Type | Meaning |
| --- | --- | --- |
| `rpc_latency_seconds` | histogram | Wall-clock round-trip latency, labeled by `provider`, `method`, `status`. |
| `rpc_slot_lag` | gauge | How many slots a provider trails the observed chain tip, by `provider`, `method`. |
| `rpc_requests_total` | counter | Request outcomes by `provider`, `method`, `status`, `error_kind`. |
| `rpc_up` | gauge | Whether a provider's most recent check succeeded. Labeled by `provider` only (no `method`), so every check writes the same series and the value is last-writer-wins across methods — treat it as a coarse per-provider liveness signal, not per-method. |

Every series also carries a `region` label so latency can be compared from each vantage point.

> **Scope (v0):** read-only RPC latency and slot lag. Not yet in scope: transaction
> sending / landing-service latency, a recommendation API, or a multi-provider SDK.

## Architecture

The monitor is a single, small Rust binary. It owns no shared mutable state beyond an atomic
"chain tip" slot and a most-recent-signature cache, so each check runs on its own Tokio task and
loop. Metrics are exposed in Prometheus text format on a local `/metrics` endpoint; a colocated
[Grafana Alloy](https://grafana.com/docs/alloy/) agent scrapes that endpoint and `remote_write`s to
Grafana Cloud.

```
                  Region A                      Region B                      Region C
            ┌──────────────────────┐      ┌──────────────────────┐      ┌──────────────────────┐
            │                      │      │                      │      │                      │
   probes   │  rpc-latency-monitor │      │  rpc-latency-monitor │      │  rpc-latency-monitor │
  ┌──────┐  │   │  :9464/metrics   │      │   │  :9464/metrics   │      │   │  :9464/metrics   │
  │ RPC  │◄─┤   ▼                  │      │   ▼                  │      │   ▼                  │
  │ prov │  │  Grafana Alloy       │      │  Grafana Alloy       │      │  Grafana Alloy       │
  └──────┘  └──────────┬───────────┘      └──────────┬───────────┘      └──────────┬───────────┘
                       │ remote_write                │                              │
                       └─────────────────────────────┼──────────────────────────────┘
                                                      ▼
                                         ┌─────────────────────────┐
                                         │      Grafana Cloud       │
                                         │  (Prometheus + Grafana)  │
                                         │   dashboards / panels    │
                                         └─────────────────────────┘
```

```mermaid
flowchart LR
  subgraph R1["VM — region A"]
    M1[rpc-latency-monitor<br/>:9464/metrics] --> A1[Grafana Alloy]
  end
  subgraph R2["VM — region B"]
    M2[rpc-latency-monitor<br/>:9464/metrics] --> A2[Grafana Alloy]
  end
  P[(RPC providers)] -. probed by .-> M1
  P -. probed by .-> M2
  A1 -- remote_write --> GC[(Grafana Cloud<br/>Prometheus + Grafana)]
  A2 -- remote_write --> GC
```

The "tip" slot used for slot-lag is, by default, the **max `processed` slot observed across all
providers** — so the reference depends on no single provider. Optionally a dedicated endpoint can be
polled for the reference slot instead.

## Quickstart (local)

Requires a recent stable Rust toolchain (see [`rust-toolchain.toml`](../rust-toolchain.toml)). Run the
commands below from `rpc-monitor/`.

```bash
cp config.example.yaml config.yaml      # edit providers / checks / region

# Provider credentials are substituted into ${ENV_VAR} placeholders in config.yaml.
cp .env.example .env                     # fill in HELIUS_API_KEY, etc.
set -a; source .env; set +a

cargo run --release -- --config config.yaml
curl localhost:9464/metrics
```

Secrets are kept out of the config file: provider URLs use `${ENV_VAR}` placeholders that are
resolved from the environment at startup, and the URLs are redacted in logs.

Or bring up the full local stack (monitor + Prometheus + Grafana, dashboard auto-provisioned at
<http://localhost:3000>):

```bash
cp config.example.yaml config.yaml       # mounted into the monitor container
docker compose -f deploy/docker-compose.yaml up --build
```

## Configuration

Full reference: [`config.example.yaml`](./config.example.yaml). Durations accept humantime strings
(`"500ms"`, `"2s"`, `"1m"`). Top-level keys:

| Key | Description |
| --- | --- |
| `region` | This instance's region tag, applied as a label to every metric. Can be overridden at runtime by the `MONITOR_REGION` environment variable. |
| `server.bind` | Address for the Prometheus `/metrics` and `/health` endpoints (default `0.0.0.0:9464`). In production, bind to `127.0.0.1` so only the local Alloy agent can scrape. |
| `reference_slot.source` | `max_observed` (neutral; highest `processed` slot seen across providers) or `endpoint` (poll a dedicated RPC). |
| `reference_slot.endpoint` / `poll_interval` | Optional dedicated endpoint and poll cadence, required when `source: endpoint`. |
| `providers[]` | List of `{ name, url }`. `url` may contain `${ENV_VAR}` placeholders. Names must be unique. |
| `checks[]` | List of `{ method, interval, jitter }`. Each check runs on its own loop at a slot inside `interval`, from a hash of the hostname, provider, method and current hour. Checks spread evenly, keep their slot after a restart, and move to a new slot each hour. `jitter` adds a random delay of up to that value after each slot. |
| `request_timeout` | Per-request timeout for outbound RPC calls (default `10s`). |

### Providers

Each provider is a name plus a URL. Credentials live only in the environment:

```yaml
providers:
  - name: helius
    url: "https://mainnet.helius-rpc.com/?api-key=${HELIUS_API_KEY}"
  - name: triton
    url: "https://${TRITON_HOST}/${TRITON_TOKEN}"
  - name: quicknode
    url: "${QUICKNODE_URL}"
  - name: chainstack
    url: "${CHAINSTACK_URL}"
  - name: fluxrpc
    url: "https://cdn.fluxrpc.com?key=${FLUXRPC_KEY}"
  - name: solanavibestation
    url: "https://elite.rpc.solanavibestation.com/?api_key=${SOLANAVIBESTATION_API_KEY}"
  - name: carbium
    url: "https://services.carbium.sh/${CARBIUM_API_KEY}"
  - name: erpc
    url: "https://edge.erpc.global/?api-key=${ERPC_API_KEY}"
  - name: digitalenergy
    url: "https://rpc.digital-energy.io/?api-key=${DIGITALENERGY_API_KEY}"
  - name: rpcfast
    url: "https://solana-rpc.rpcfast.com/?api_key=${RPCFAST_API_KEY}"
```

### Checks

The read methods currently supported, showing each config `method:` value, its JSON-RPC call,
and the Prometheus `method` **label** emitted for it. Query Grafana/PromQL with the label form
(e.g. `rpc_latency_seconds{method="getBlock_recent"}`), which is camelCase and not always equal
to either the config value or the raw JSON-RPC name:

| Check (`method:` value) | JSON-RPC call | Prometheus `method` label | Notes |
| --- | --- | --- | --- |
| `get_health` | `getHealth` | `getHealth` | Liveness; validated to be `"ok"`. |
| `get_slot` | `getSlot` | `getSlot` | `processed` commitment; feeds the reference tip. |
| `get_latest_blockhash` | `getLatestBlockhash` | `getLatestBlockhash` | `processed`; validated to return a blockhash. |
| `get_account_info` | `getAccountInfo` | `getAccountInfo` | A real account rotated from recently observed blocks (falls back to a known account); validated well-formed (a live target may since have closed). |
| `get_multiple_accounts` | `getMultipleAccounts` | `getMultipleAccounts` | A batch of accounts from recent blocks — a core trading fast-path read. |
| `get_program_accounts` | `getProgramAccounts` | `getProgramAccounts` | Rotates round-robin through the configured `gpa_targets` (real heavy query shapes: owner scans, stake-by-authority, pool enumeration by `dataSize`, holders-by-mint), **returning real account data** (no zero-length `dataSlice`). Metrics carry a `target` label with the target's name. |
| `get_token_accounts_by_owner` | `getTokenAccountsByOwner` | `getTokenAccountsByOwner` | All token accounts for an owner with a large, stable set. With `gpa_derive` enabled, alternates with a freshly derived owner (`target="derived_token_by_owner"`) so the query can't be special-cased. |
| `get_block_recent` | `getBlock` | `getBlock_recent` | A recent block a fixed depth behind the tip, **`transactionDetails: full`** (a real block fetch); also seeds the live account pool. |
| `get_block_archival` | `getBlock` | `getBlock_archival` | A full block ~40M slots back, retained only by archival nodes (non-archival tiers correctly error). Driven by the coordinated archival round (below), not a per-provider loop: every provider is asked the **same random, never-repeated** old slot so latency is comparable and blockhashes can be cross-checked. |
| `get_transaction_recent` | `getTransaction` | `getTransaction_recent` | A signature freshly discovered by `get_signatures_for_address`. |
| `get_signatures_for_address` | `getSignaturesForAddress` | `getSignaturesForAddress` | A permanently busy address at `confirmed`, `limit` 1000 (a full page, not just the head). The head signature's slot is the response's observed slot, so a cached page scores `stale`. |

### Regions

Each running instance tags its metrics with a `region` label, so the same checks can be compared
across vantage points. A typical fleet spans North America, Europe, and Asia. Adding or removing a
vantage point is purely a matter of running another instance with a different `region` value — no
code changes required.

## Registering your tip accounts (for senders)

Sender/landing providers on the tip leaderboard label their own tip accounts in
[`sender/tip-accounts.json`](./sender/tip-accounts.json) — including private/rotating addresses. Open a PR with your
addresses and a per-address ownership signature; CI validates the claim and the pipeline picks it up
within about an hour of merge. Unlisted addresses mean undercounted volume for you. See
[`sender/README.md`](./sender/README.md).

## Adding your RPC (for providers)

We welcome RPC providers adding themselves. Inclusion is neutral and additive — no code changes, just
configuration — and everyone is measured on identical terms (same methods, regions, cadence, and code).

**Stated coverage & regional endpoints**

By default every provider is measured from every vantage point with one global URL. Two optional
per-provider fields adjust that, and both are public in this repo so coverage is never a private deal:

- `geos`: the geo groups you serve (e.g. `[us-east, us-west, eu-central, eu-west]`). Vantages outside
  your stated coverage skip you entirely — you have no rows there, rather than bad ones. The tradeoff
  is visible to users: a provider with narrower coverage is absent from those regional panels.
- `region_urls`: per-region endpoint overrides, so a vantage hits your nearest regional endpoint
  instead of a global load balancer. These must be the same public URLs your customers use.

**Eligibility**

- A standard **Solana mainnet JSON-RPC** endpoint.
- A **read-only** credential we can use to probe 24/7 from all regions.
- You accept **equal treatment**: the same check suite, regions, and cadence as every other provider,
  with no preferential routing or pay-to-play.

**Steps**

1. **Open a PR** adding your entry to the `providers:` list in
   [`config.example.yaml`](./config.example.yaml). Add your entry in alphabetical order by `name`
   (lowercase, your brand, must be unique), and put any secret in a `${ENV_VAR}` placeholder — **never
   inline a real key or token in the PR**:

   ```yaml
   providers:
     # ...existing providers...
     - name: yourrpc
       url: "https://your-endpoint.example.com/?api-key=${YOURRPC_API_KEY}"
       # or, if the whole URL is the secret:
       # url: "${YOURRPC_URL}"
   ```

2. **In the PR description**, include: your provider name, the endpoint's location/anycast coverage,
   which `${ENV_VAR}` holds the secret, and a contact.

3. **Send the actual credential out-of-band.** Because this is a public repo, the real key/URL must
   **not** appear in the PR. Share it with the Solana Foundation through your VIP Trading Program
   contact. If you don't have one, open a [GitHub issue](https://github.com/solana-foundation/rpc-latency-monitor/issues)
   asking us to set up a secure channel — do **not** put the secret in the issue. We store credentials
   in our secret manager, never in git.

4. **We review and deploy.** Once merged, we add the credential to the deployment and roll your
   endpoint out across all regions. Your series then appear on the dashboards.

> **Before your numbers go public**, we share your current data with you and give a review window to
> flag any misconfiguration (regional routing, key tier, rate limits). No provider is surprised by
> their own numbers going live.

**Correcting your data.** If a region looks mis-routed, a key is on the wrong tier, or rate limits are
skewing results, open an issue or PR — the methodology and config are open source and fully auditable,
so we fix the setup, not the numbers.

## Deployment

The full deployment — terraform for the cloud fleets, ansible for bare metal, the deploy
workflow, alert rules, and the fleet runtime config — lives in this repo under
[`deploy/`](./deploy), so operations are as auditable as the methodology. The
Solana Foundation runs the monitor across four infrastructures (GCP, AWS, and two bare-metal
providers); the original GCP fleet spans seven regions across North America, Europe, and Asia:

| Region | Location | Infra |
|--------|----------|-------|
| us-east4 / us-east-1 / nyc / ewr2 / pit1 | Virginia, New York, Newark, Pittsburgh (US East) | gcp, aws, latitude, tsw |
| us-west2 / us-west-1 / lax / lax1 | Los Angeles, N. California (US West) | gcp, aws, latitude, tsw |
| europe-west2 / eu-west-2 / eu-west-1 / lon / lon1 | London, Dublin (EU West) | gcp, aws, latitude, tsw |
| europe-west3 / europe-west4 / eu-central-1 / fra / fra2 / ams / ams3 | Frankfurt, Amsterdam (EU Central) | gcp, aws, latitude, tsw |
| asia-northeast1 / ap-northeast-1 / tyo / tyo2 | Tokyo (AP Northeast) | gcp, aws, latitude, tsw |
| asia-southeast1 / ap-southeast-1 / sgp / sgp2 | Singapore (AP Southeast) | gcp, aws, latitude, tsw |

Each container exports Prometheus metrics that are scraped locally and forwarded to Grafana Cloud.
Alloy stamps every series with `infra` and `host` (the machine's hostname), so two boxes that
report the same `region` never collide into one series. The GCP deploy resets exactly the
instances in terraform's `monitor_instances` output; anything else carrying the
`service=rpc-latency-monitor` label is reported as a warning and left alone. The AWS deploy
reboots each instance terraform kept (a replaced one already started fresh), and every boot
downloads the Doppler secrets again, so a rotated provider key reaches all three fleets with a
plain redeploy.

### Accessing the VMs

There is no shared bastion; each fleet is reached through its own provider. Bare-metal hosts run
Ubuntu, with the monitor and Alloy running as systemd units under the `rpc-monitor` service user.
GCP runs Container-Optimized OS and AWS runs Amazon Linux 2023; both run the monitor and Alloy
as `rpc-monitor` / `alloy` Docker containers.

| Infra | Where the hosts are listed | Console | Shell |
|-------|----------------------------|---------|-------|
| latitude | [`deploy/ansible/inventory/latitude.yml`](./deploy/ansible/inventory/latitude.yml) (IP per host) | [latitude.sh/dashboard](https://www.latitude.sh/dashboard) | `ssh ubuntu@<ansible_host>` |
| tsw | [`deploy/ansible/inventory/teraswitch.yml`](./deploy/ansible/inventory/teraswitch.yml) (IP per host) | [teraswitch.com](https://teraswitch.com) → customer login | `ssh ubuntu@<ansible_host>` |
| gcp | `terraform -chdir=deploy/gcp/terraform output monitor_instances` | [Compute Engine → VM instances](https://console.cloud.google.com/compute/instances) (filter `service=rpc-latency-monitor`) | `gcloud compute ssh <instance> --zone <zone> --project "$PROJECT"` |
| aws | `terraform -chdir=deploy/aws/terraform output` | [EC2 → Instances](https://console.aws.amazon.com/ec2/home#Instances:) per region | `aws ssm start-session --target <instance-id> --region <region>` |

Bare-metal SSH keys are the ones provisioned through each provider's console; the ansible
playbooks (`deploy/ansible/*.yml`) use the same `ubuntu` user and are the preferred way to change
anything on those hosts. Host health for every VM, on any infra, is on the **RPC Monitor Hosts**
Grafana board (see [Dashboards](#dashboards)), so a shell is only needed to debug something the
metrics cannot explain.

To restart services on tsw hosts without SSH access or a deploy (e.g. when a provider moves an
endpoint and our probes must drop keep-alive connections), run the **Restart tsw services**
workflow: `gh workflow run restart-tsw.yml -f hosts=fra2,ams3 -f services=rpc-monitor,grpc-bench`.
`hosts` takes inventory host names or regions, or `all`.

The bare-metal hosts also run the Yellowstone gRPC streaming benchmark from
[`grpc-monitor/`](../grpc-monitor) as a `grpc-bench` systemd unit beside `rpc-monitor` (ansible role
`grpc_bench`, built on each host from the deployed commit). It compares Helius LaserStream (nearest region), Triton, Alchemy, QuickNode, Carbium (European hosts only), ERPC (nearest region; not from pit1 or lax) and RPC Fast Spectra (Frankfurt host only) on
successful transactions only (`grpc_bench_filters.transactions_failed: false`), and writes
to the `benchmark` database on the geyser FRA ClickHouse (`clickhouse.tradeonsolana.com`,
user `benchmark_writer`). Grafana reads it through the `benchmark-clickhouse` datasource (same host, `grafana_readonly`, default database `benchmark`).
The `GRPC_BENCH_CH_*` credentials in Doppler `prd` are the ones the hosts use, yet connecting
with them from outside the hosts fails with `AUTHENTICATION_FAILED`: ClickHouse reports a source
address the user isn't allowed from the same way as a wrong password, so this doesn't mean the
secret is stale. To inspect the data from elsewhere, query through the
datasource instead, e.g. Grafana's `/api/ds/query` with datasource uid `benchmark-clickhouse`.
It rolls out separately from rpc-monitor (`deploy/ansible/grpc-bench.yml`, the
`Deploy gRPC Benchmark` workflow, concurrency group and Slack messages): on every push to main that touches
`grpc-monitor/` (docs aside), the workspace manifest or its deploy files, and on manual dispatch
(optional commit and metal provider). Pushes are compared with the commit the last rollout
deployed (not the push's parent, so a run that replaced a queued one still sees its changes). If
the last rollout was a manual dispatch, or failed or was cancelled partway, that commit is unknown
and the push deploys. When
only the shared `Cargo.lock` or `group_vars/all.yml` changed since then, it deploys only if that
changes the benchmark's locked dependencies or the shared values its role reads, so routine
rpc-monitor dependency bumps don't restart it. On each host the benchmark and rpc-monitor builds
share a lock (`~/.cargo-build.lock`), so concurrent rollouts never compile both at once. Each rollout runs the benchmark's Goose migrations
once before any subscriber starts, then publishes its three dashboards from the same commit to
their own `grpc-latency` folder on solanafoundation.grafana.net (only that stack; override with
`GRPC_BENCH_GRAFANA_FOLDER_UID`; the alert rules always go to `grpc-latency` and are skipped with a
warning when that folder does not exist).
Doppler keys: `GRPC_BENCH_CH_URL` / `_USER` / `_PASSWORD`, `HELIUS_API_KEY`,
`TRITON_TOKEN` (used against Triton's Riptide endpoint, `riptide.rpcpool.com`), `ALCHEMY_URL` (its `/v2/<key>` is the gRPC x-token), `QUICKNODE_URL` (gRPC on its host at `:443`, path token as x-token), `CARBIUM_API_KEY` (rpc-monitor's key, also the gRPC x-token on `services.carbium.sh:9443`), `RPCFAST_API_KEY` (rpc-monitor's key, also the gRPC x-token on `spectra-grpc.rpcfast.com`), and optionally `GRPC_BENCH_REFERENCE_RPC_URL` (default: the public mainnet RPC).

## Dashboards

Dashboards live in [`grafana/`](./grafana). The primary board, **RPC Latency Monitor**
([`grafana/dashboard.json`](./grafana/dashboard.json)), has panels for:

- **p99 latency by provider** (templated by `$method`)
- **p50 latency by provider** (templated by `$method`)
- **Slot lag by provider**
- **Win % by provider** (templated by `$method`, `$region`)

A second board, **Sender** ([`grafana/sender-dashboard.json`](./grafana/sender-dashboard.json)),
tracks provider economics for the trading program.

A third board, **RPC Monitor Hosts** ([`grafana/host-dashboard.json`](./grafana/host-dashboard.json)),
shows system-level metrics for every VM in the fleet — CPU, memory, load, root filesystem, network,
TCP connections, disk I/O and swap — filterable by `infra`, `region` and `host`. The data comes from
Alloy's built-in [`prometheus.exporter.unix`](https://grafana.com/docs/alloy/latest/reference/components/prometheus/prometheus.exporter.unix/)
(the node-exporter collector set, shipped as `job="rpc-latency-monitor-node"` so they never match other fleets' `node_*` selectors in the shared tenant), so a slow provider can be told apart
from a starved vantage point.
Every `.json` in `grafana/` is pushed to Grafana Cloud by the `build-publish` workflow.

The **public, filterable data view** is built natively on **solana.com/data** — it queries these same
metrics server-side (read-only) and provides an on-brand UI with provider / region / method / time-range
filters. The Grafana boards stay as the internal / full dashboards.

Scrape and `remote_write` are configured in [`grafana/alloy-config.alloy`](./grafana/alloy-config.alloy)
(60s scrape of `127.0.0.1:9464` plus the host exporter, forwarding to Grafana Cloud via `GRAFANA_CLOUD_*` env vars).

## Methodology

The measurements are designed to be neutral and reproducible:

- **Fresh, no-cache probes.** Every request sets `Cache-Control: no-cache` and `Pragma: no-cache`,
  and targets move each cycle to defeat caching and hard-coded-target gaming: `get_block_recent`
  fetches a moving slot behind the tip, `get_transaction_recent` chases a signature freshly surfaced
  by `get_signatures_for_address`, and the account reads (`get_account_info`, `get_multiple_accounts`)
  rotate over **real accounts observed in recent blocks** rather than a fixed address.
  `get_signatures_for_address` targets a permanently busy address whose first page churns every slot.
  We measure live read performance, not cache hits.
- **Response validation.** A `200` with an empty, null, or truncated payload is scored as a failure,
  not a fast success — a null account, a zero-transaction block, or an empty signature page cannot
  win on latency. Queries are also sized to do real work: `get_block_recent` uses
  `transactionDetails: full`, and `get_program_accounts` returns real account data (no zero-length
  `dataSlice`).
- **Win %.** For a given method and region, the dashboards compute how often each provider was the
  fastest responder, complementing raw p50/p99 latency so a provider can't win on averages while
  losing on consistency.
- **Per-region.** Identical checks run from every vantage point, each tagged with a `region` label,
  so latency reflects the network path a real client would see from that location.
- **Neutral reference tip.** Slot lag is measured against the Foundation's own reference RPC node
  when configured (`reference_slot.source: endpoint`), combined with the highest `processed` slot
  observed across *all* providers by `max()` — no single provider can define "the truth" or poison
  the tip for others.
- **Content verification.** Provider responses are verified after the fact against the reference
  node — blockhashes, account existence and counts, transaction slots, clock timestamps — so data
  stamped with a fresh slot must actually be fresh. Archival responses (`getBlock`/`getTransaction`
  ~40M slots back) can't use the reference node (it runs a limited ledger); instead a coordinated
  round asks every provider the same **random, never-repeated** old slot and cross-checks their
  blockhashes against each other (majority = truth, outlier = mismatch) — no external endpoint, and
  a moving slot can't be pre-seeded. See [`docs/anti-gaming.md`](./docs/anti-gaming.md) for the full
  design — including why a dedicated reference node is used for recent data (rather than cross-provider
  consensus, which only works for immutable archival), and how delayed-but-honest data is kept distinct
  from fabrication.
- **gPA index (note).** The `get_program_accounts` check is a deliberately heavy query. It rotates
  through a curated, config-driven list of real query shapes (`gpa_targets`) rather than a single
  hard-coded filter, so providers can't special-case one query — while staying static enough that
  results are comparable across providers and verifiable against the reference node. Optionally
  (`gpa_derive`), fresh memcmp-scoped targets are also derived from live chain data on an interval:
  mint and owner anchors harvested from recently observed token accounts, size-bounded by a
  count-only preflight against the reference node, joining the rotation as
  `derived_token_by_mint` / `derived_token_by_owner` — so even the query shapes rotate
  unpredictably. It is the most demanding read in the suite and is tracked as its own signal (per
  `target`) of how providers handle expensive index-style requests; it is weighted separately from
  the lightweight checks rather than averaged into them.

Outcomes are classified precisely — see [`docs/error-kinds.md`](./docs/error-kinds.md) for the full
label taxonomy — so a slow-but-correct provider is never conflated with a fast-but-failing (or
fast-but-empty) one. HTTP 4xx (including 429) is neutral: it reflects the monitor's own key, request,
or rate plan, never provider serving quality. The rotating `get_multiple_accounts` batch is anchored
by one permanent account so a batch of since-closed ephemeral accounts can't register as a provider
failure.

## Contributing

Contributions are welcome. Before opening a PR, make sure the same checks CI runs pass locally:

```bash
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```

Please keep changes focused, prefer self-documenting code over comments, and follow the existing
metric and configuration conventions. New providers and regions should be additive and require no
code changes — they are configuration. If you are an RPC provider adding yourself, see
[Adding your RPC (for providers)](#adding-your-rpc-for-providers).

The public-facing data view is built natively on **solana.com/data**, which queries these metrics
server-side (read-only) and owns the on-brand UI and filters; the Grafana boards stay internal.

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](../LICENSE).
