# rpc-latency-monitor

Neutral, read-only latency monitoring for Solana infrastructure providers, run by the Solana
Foundation.

| Component | What it measures | Docs |
| --- | --- | --- |
| [`rpc-monitor/`](./rpc-monitor) | JSON-RPC read latency, slot lag and errors per provider and region | [README](./rpc-monitor/README.md) |
| [`grpc-monitor/`](./grpc-monitor) | Yellowstone gRPC streaming latency: who delivers the same accounts, transactions and slots first, and who misses deadlines | [README](./grpc-monitor/README.md) |

Each component is its own crate in the root Cargo workspace, so components build, release and
roll out independently. `grpc-monitor` runs on the rpc-monitor bare-metal hosts and deploys from
`rpc-monitor/deploy/ansible` (role `grpc_bench`) through its own workflow; see
[Deployment](./rpc-monitor/README.md#deployment).

```bash
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```

Licensed under the Apache License, Version 2.0. See [LICENSE](./LICENSE).
