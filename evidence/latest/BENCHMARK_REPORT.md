# edge-ipc-bus Quantitative Benchmark & Chaos Report

- **Generated (UTC)**: `2026-12-15T02:41:56Z`
- **Git Commit**: `acc2443`
- **Kernel / OS**: `Linux-6.18.33.2-microsoft-standard-WSL2-x86_64-with-glibc2.35`
- **Architecture / vCPUs**: `x86_64` / `32`
- **Compiler**: `g++ (Ubuntu 11.4.0-1ubuntu1~22.04.4) 11.4.0`
- **Sanitizers**: ASan+UBSan `PASS`, TSan `PASS`

## 1. Multi-Process IPC Throughput & Latency (UDS Copy vs `memfd` Zero-Copy)

| Payload | Transport | Throughput (MB/s) | Rate (msg/s) | P50 (us) | P95 (us) | P99 (us) | Max (us) | Broker Peak RSS (KiB) | Producer Peak RSS (KiB) | Consumer Peak RSS (KiB) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | `uds_copy` | 321.82 | 82385 | 4894.2 | 7631.9 | 7987.5 | 8019.2 | 3564 | 3840 | 1628 |
| 4 KiB | `memfd_zerocopy` | 780.07 | 199698 | 73.2 | 132.6 | 159.4 | 169.9 | 3580 | 1804 | 1748 |
| 64 KiB | `uds_copy` | 411.11 | 6578 | 52078.6 | 83259.7 | 85984.2 | 86866.1 | 3640 | 34548 | 1864 |
| 64 KiB | `memfd_zerocopy` | 13108.30 | 209733 | 72.9 | 163.8 | 183.8 | 192.6 | 3640 | 1868 | 1748 |
| 1 MiB | `uds_copy` | 458.04 | 458 | 238601.0 | 248792.0 | 250897.0 | 253970.0 | 9356 | 37456 | 4680 |
| 1 MiB | `memfd_zerocopy` | 256867.00 | 256867 | 66.1 | 108.1 | 132.4 | 140.3 | 3592 | 2832 | 1740 |

### Speedup Summary (`memfd_zerocopy` vs `uds_copy`)

- **4 KiB**: throughput `2.42x` (321.8 -> 780.1 MB/s), P50 latency `66.82x` lower (4894.2 -> 73.2 us)
- **64 KiB**: throughput `31.89x` (411.1 -> 13108.3 MB/s), P50 latency `714.31x` lower (52078.6 -> 72.9 us)
- **1 MiB**: throughput `560.79x` (458.0 -> 256867.0 MB/s), P50 latency `3609.37x` lower (238601.0 -> 66.1 us)

## 2. Multi-Process Chaos & Fault Injection Gates

- **Overall Gate**: `PASS`

| Scenario | Result | Key Measured Evidence |
|---|---|---|
| `concurrent_storm` | PASS | 8 concurrent UDS+TCP Pub/Sub & RPC child processes |
| `slow_consumer_backpressure` | PASS | `messages_dropped_total=9`, Broker RSS `3.88 MiB` (< 64 MiB) |
| `sigkill_shm_orphan_and_fd_leak` | PASS | 12 random `SIGKILL`s, `shm_orphans_reclaimed_total=36`, open FDs `10 -> 10` |
| `sigterm_graceful_shutdown` | PASS | Clean exit code `0`, UDS unlinked, shutdown `10.28 ms` (< 200 ms) |
