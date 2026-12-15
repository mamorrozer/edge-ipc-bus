# edge-ipc-bus Quantitative Benchmark & Chaos Report

- **Generated (UTC)**: `2026-12-15T05:13:51Z`
- **Git Commit**: `1015d1e`
- **Kernel / OS**: `Linux-6.18.33.2-microsoft-standard-WSL2-x86_64-with-glibc2.35`
- **Architecture / vCPUs**: `x86_64` / `32`
- **Compiler**: `g++ (Ubuntu 11.4.0-1ubuntu1~22.04.4) 11.4.0`
- **Sanitizers**: ASan+UBSan `PASS`, TSan `PASS`

## 1. Multi-Process IPC Throughput & Latency (UDS Copy vs `memfd` Zero-Copy)

| Payload | Transport | Throughput (MB/s) | Rate (msg/s) | P50 (us) | P95 (us) | P99 (us) | Max (us) | Broker Peak RSS (KiB) | Producer Peak RSS (KiB) | Consumer Peak RSS (KiB) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | `uds_copy` | 307.12 | 78622 | 4540.0 | 7675.6 | 7968.9 | 8034.6 | 3580 | 3776 | 1628 |
| 4 KiB | `memfd_zerocopy` | 803.38 | 205666 | 75.3 | 137.0 | 153.8 | 162.0 | 3592 | 1804 | 1748 |
| 64 KiB | `uds_copy` | 393.11 | 6290 | 57280.4 | 88253.9 | 91367.8 | 92031.2 | 3676 | 34548 | 1864 |
| 64 KiB | `memfd_zerocopy` | 16107.60 | 257721 | 54.8 | 109.7 | 165.7 | 176.7 | 3612 | 1868 | 1748 |
| 1 MiB | `uds_copy` | 448.66 | 449 | 263955.0 | 273625.0 | 275985.0 | 276348.0 | 9380 | 37456 | 4680 |
| 1 MiB | `memfd_zerocopy` | 266076.00 | 266076 | 52.3 | 124.6 | 183.7 | 186.0 | 3596 | 2832 | 1740 |

### Speedup Summary (`memfd_zerocopy` vs `uds_copy`)

- **4 KiB**: throughput `2.62x` (307.1 -> 803.4 MB/s), P50 latency `60.29x` lower (4540.0 -> 75.3 us)
- **64 KiB**: throughput `40.97x` (393.1 -> 16107.6 MB/s), P50 latency `1045.57x` lower (57280.4 -> 54.8 us)
- **1 MiB**: throughput `593.05x` (448.7 -> 266076.0 MB/s), P50 latency `5042.31x` lower (263955.0 -> 52.3 us)

## 2. Multi-Process Chaos & Fault Injection Gates

- **Overall Gate**: `PASS`

| Scenario | Result | Key Measured Evidence |
|---|---|---|
| `concurrent_storm` | PASS | 8 concurrent UDS+TCP Pub/Sub & RPC child processes |
| `slow_consumer_backpressure` | PASS | `messages_dropped_total=9`, Broker RSS `3.83 MiB` (< 64 MiB) |
| `sigkill_shm_orphan_and_fd_leak` | PASS | 12 random `SIGKILL`s, `shm_orphans_reclaimed_total=36`, open FDs `11 -> 11` |
| `sigterm_graceful_shutdown` | PASS | Clean exit code `0`, UDS unlinked, shutdown `10.15 ms` (< 200 ms) |
