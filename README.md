# edge-ipc-bus

High-performance, crash-resilient C++17 IPC bus for embedded Linux multi-process architectures (robotics, automotive IVI, smart cameras). Combines an edge-triggered `epoll` control plane (Pub/Sub, Unary RPC, heartbeat, Prometheus) with a `memfd` + `SCM_RIGHTS` zero-copy shared memory data plane and automatic `SIGKILL` orphan reclamation.

---

## Architecture

```mermaid
flowchart LR
    subgraph Producer["Producer Process"]
        P_APP["Camera / Sensor App"]
        P_SHM["ShmPool (memfd + mmap)"]
    end

    subgraph Broker["edge-ipc-broker (epoll ET + timerfd + signalfd)"]
        B_CTRL["Control Plane\nTopicRouter + Unary RPC + Heartbeat"]
        B_BP["Backpressure\nHigh/Low Watermark + DropOldest/Disconnect"]
        B_OBS["Observability\nedge-ipc-ctl + HTTP /metrics"]
    end

    subgraph SubUDS["Local Subscriber (UDS)"]
        S_UDS["IpcClient (UDS)"]
        S_SHM["Zero-Copy ReadLease\n(mmap via SCM_RIGHTS)"]
    end

    subgraph SubTCP["Remote Subscriber (TCP)"]
        S_TCP["IpcClient (TCP)"]
    end

    P_APP -->|1. Write frame| P_SHM
    P_APP -->|2. SHM_REGISTER + memfd SCM_RIGHTS| B_CTRL
    P_APP -->|3. SHM_PUBLISH slot_idx, gen| B_CTRL
    B_CTRL -->|4a. SHM_ATTACH fd + SHM_NOTIFY| S_UDS
    S_UDS -->|5a. Direct mmap read| P_SHM
    B_CTRL -->|4b. Fallback copy PUBLISH| S_TCP
    B_CTRL --> B_BP
    B_CTRL --> B_OBS
```

### Binary Wire Protocol (24-byte Little-Endian Header)

| Offset | Size | Field | Description |
|---:|---:|---|---|
| 0 | 4 | `magic` | `0x45495043` (`"EIPC"`) |
| 4 | 1 | `version` | Protocol version (`1`) |
| 5 | 1 | `type` | `HELLO`, `PUBLISH`, `SUBSCRIBE`, `RPC_REQ/RESP`, `SHM_REGISTER/ATTACH/PUBLISH/NOTIFY`, `ADMIN_REQ/RESP`, `HEARTBEAT` |
| 6 | 2 | `flags` | `FLAG_HAS_FD (0x01)`, `FLAG_ZERO_COPY (0x02)`, `FLAG_ONEWAY (0x04)` |
| 8 | 8 | `req_id` | Request correlation ID |
| 16 | 4 | `payload_len` | Payload length in bytes (validated against `max_payload_size` before buffering) |
| 20 | 4 | `crc32` | IEEE 802.3 CRC32 over header `[0..20)` + payload |

### Shared-Memory Slot State Machine (`SIGKILL` Resilient)

```mermaid
stateDiagram-v2
    [*] --> FREE
    FREE --> WRITING: try_allocate() [owner_pid, lease_deadline]
    WRITING --> READY: commit() [ref_count = N]
    WRITING --> FREE: abort_write()
    READY --> READING: acquire_read() [gen == expected_gen]
    READING --> RECLAIMING: release_read() [ref_count == 0]
    WRITING --> RECLAIMING: reclaim_orphans() [dead/zombie PID or lease expired]
    READY --> RECLAIMING: reclaim_orphans() [dead/zombie PID or lease expired]
    READING --> RECLAIMING: reclaim_orphans() [dead/zombie PID or lease expired]
    RECLAIMING --> FREE: generation++ & reset metadata
```

---

## 3-Minute Quickstart

### 1. Build & Run All Tests

```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release -j$(nproc)
ctest --test-dir build-release --output-on-failure --timeout 30
```

### 2. Run the Self-Contained Zero-Copy + RPC Demo

```bash
./build-release/demo_pipeline
```

### 3. Run the Daemon, CLI & Prometheus Endpoint

```bash
# Terminal 1: Start broker with UDS, TCP, and Prometheus HTTP
./build-release/edge-ipc-broker \
  --uds /tmp/edge-ipc-bus.sock \
  --tcp 127.0.0.1:19870 \
  --metrics-port 19090

# Terminal 2: Inspect live runtime state
./build-release/edge-ipc-ctl --uds /tmp/edge-ipc-bus.sock ping
./build-release/edge-ipc-ctl --uds /tmp/edge-ipc-bus.sock stats
./build-release/edge-ipc-ctl --uds /tmp/edge-ipc-bus.sock peers
./build-release/edge-ipc-ctl --uds /tmp/edge-ipc-bus.sock topics
curl -s http://127.0.0.1:19090/metrics
```

### 4. One-Command Full Reproduction (Release + ASan/UBSan + TSan + Chaos + Benchmark)

```bash
./scripts/reproduce_all.sh
```

---

## Measured Evidence (`evidence/latest/`)

All results below were measured on `Linux-6.18.33.2-microsoft-standard-WSL2-x86_64` (`g++ 11.4.0`, Release build, 3 separate OS processes: Broker + Producer + Consumer). Full raw data: [BENCHMARK_REPORT.md](evidence/latest/BENCHMARK_REPORT.md) and [summary.json](evidence/latest/summary.json).

### Multi-Process IPC Performance: UDS Copy vs `memfd` Zero-Copy

| Payload | `uds_copy` Throughput | `memfd_zerocopy` Throughput | `uds_copy` P50 Latency | `memfd_zerocopy` P50 Latency | Broker Peak RSS |
|---:|---:|---:|---:|---:|---:|
| **4 KiB** | 321.82 MB/s (82,385 msg/s) | **780.07 MB/s** (199,698 msg/s) | 4,894.2 us | **73.2 us** (66.8x lower) | 3,564 -> 3,580 KiB |
| **64 KiB** | 411.11 MB/s (6,578 msg/s) | **13,108.30 MB/s** (209,733 msg/s) | 52,078.6 us | **72.9 us** (714.3x lower) | 3,640 -> 3,640 KiB |
| **1 MiB** | 458.04 MB/s (458 msg/s) | **256,867.00 MB/s** (256,867 msg/s) | 238,601.0 us | **66.1 us** (3,609x lower) | 9,356 -> **3,592 KiB** |

### Chaos & Sanitizer Quality Gates

- **ASan + UBSan**: `PASS` (5/5 CTest suites)
- **TSan** (`setarch x86_64 -R`): `PASS` (4/4 `tsan_safe` suites, zero data races)
- **`concurrent_storm`**: `PASS` (8 concurrent UDS + TCP Pub/Sub & RPC child processes)
- **`slow_consumer_backpressure`**: `PASS` (`messages_dropped_total=9`, Broker RSS `3.88 MiB` < 64 MiB)
- **`sigkill_shm_orphan_and_fd_leak`**: `PASS` (12 random `SIGKILL`s across 3 waves, `shm_orphans_reclaimed_total=36`, Broker open FDs `10 -> 10`)
- **`sigterm_graceful_shutdown`**: `PASS` (clean exit `0`, UDS socket unlinked, `10.28 ms` < 200 ms)

---

## Verification Scope & Unverified Embedded Boundaries

This project has been **verified on**:
- x86_64 WSL2 Linux (`6.18.33.2-microsoft-standard-WSL2`, Ubuntu 22.04, `g++ 11.4.0`) with real `fork()`/`execv()`, `epoll` ET, `eventfd`, `timerfd`, `signalfd`, `memfd_create`, `SCM_RIGHTS`, ASan+UBSan, and TSan (`setarch x86_64 -R` to avoid Linux 6.18 ASLR mapping conflicts with GCC 11 `libtsan0`).

The following target environments are **NOT verified** in this repository and require on-target qualification before production deployment:
1. **ARM64 / RISC-V Weak Memory Ordering**: Acquire/release fences in `ShmPool` and `ShmRingView` are standard C++17 `std::atomic`, but have not been stress-tested on physical ARM64/RISC-V multi-core silicon.
2. **Multi-Socket NUMA & Cache Coherency**: No NUMA-aware memory pinning (`mbind`/`numactl`) is implemented.
3. **`PREEMPT_RT` Hard Real-Time Jitter**: `edge-ipc-broker` is an event-driven user-space daemon without `SCHED_FIFO`, `mlockall`, or bounded worst-case execution time (WCET) guarantees.
4. **Big-Endian Targets**: Control-plane framing uses explicit little-endian encoding, but shared-memory `ShmPoolHeader`/`SlotMeta` assume host endianness across local processes.
5. **Long-Soak Cgroup OOM / Thermal Throttling**: Chaos runs cover seconds-scale bursts, not 24h+ embedded soak tests under tight cgroup memory limits.

---

## License

MIT License — see [LICENSE](LICENSE).
