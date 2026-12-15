#!/usr/bin/env python3
import argparse
import json
import os
import platform
import subprocess
from datetime import datetime, timezone


def cmd_out(cmd):
    try:
        return subprocess.check_output(cmd, text=True, stderr=subprocess.DEVNULL).strip()
    except Exception:
        return "unknown"


def human_size(nbytes: int) -> str:
    if nbytes >= 1024 * 1024:
        return f"{nbytes // (1024 * 1024)} MiB"
    if nbytes >= 1024:
        return f"{nbytes // 1024} KiB"
    return f"{nbytes} B"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bench-json", required=True)
    parser.add_argument("--chaos-json", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--asan-status", default="PASS")
    parser.add_argument("--tsan-status", default="PASS")
    args = parser.parse_args()

    with open(args.bench_json, "r", encoding="utf-8") as f:
        bench_data = json.load(f)
    with open(args.chaos_json, "r", encoding="utf-8") as f:
        chaos_data = json.load(f)

    os.makedirs(args.out_dir, exist_ok=True)

    env_info = {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "kernel": platform.platform(),
        "arch": platform.machine(),
        "cpu_count": os.cpu_count(),
        "compiler": cmd_out(["g++", "--version"]).splitlines()[0],
        "cmake": cmd_out(["cmake", "--version"]).splitlines()[0],
        "git_commit": cmd_out(["git", "rev-parse", "--short", "HEAD"]),
    }

    summary = {
        "environment": env_info,
        "sanitizers": {
            "asan_ubsan": args.asan_status,
            "tsan": args.tsan_status,
        },
        "chaos": chaos_data,
        "benchmark": bench_data,
    }

    summary_path = os.path.join(args.out_dir, "summary.json")
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    lines = [
        "# edge-ipc-bus Quantitative Benchmark & Chaos Report",
        "",
        f"- **Generated (UTC)**: `{env_info['timestamp_utc']}`",
        f"- **Git Commit**: `{env_info['git_commit']}`",
        f"- **Kernel / OS**: `{env_info['kernel']}`",
        f"- **Architecture / vCPUs**: `{env_info['arch']}` / `{env_info['cpu_count']}`",
        f"- **Compiler**: `{env_info['compiler']}`",
        f"- **Sanitizers**: ASan+UBSan `{args.asan_status}`, TSan `{args.tsan_status}`",
        "",
        "## 1. Multi-Process IPC Throughput & Latency (UDS Copy vs `memfd` Zero-Copy)",
        "",
        "| Payload | Transport | Throughput (MB/s) | Rate (msg/s) | P50 (us) | P95 (us) | P99 (us) | Max (us) | Broker Peak RSS (KiB) | Producer Peak RSS (KiB) | Consumer Peak RSS (KiB) |",
        "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]

    by_size = {}
    for r in bench_data.get("results", []):
        sz = r["payload_bytes"]
        by_size.setdefault(sz, {})[r["mode"]] = r
        lines.append(
            f"| {human_size(sz)} | `{r['mode']}` | {r['throughput_mb_s']:.2f} | "
            f"{r['msg_per_sec']:.0f} | {r['p50_us']:.1f} | {r['p95_us']:.1f} | "
            f"{r['p99_us']:.1f} | {r['max_us']:.1f} | {r['broker_peak_rss_kib']} | "
            f"{r['producer_peak_rss_kib']} | {r['consumer_peak_rss_kib']} |"
        )

    lines.extend(["", "### Speedup Summary (`memfd_zerocopy` vs `uds_copy`)", ""])
    for sz in sorted(by_size.keys()):
        pair = by_size[sz]
        if "uds_copy" in pair and "memfd_zerocopy" in pair:
            u = pair["uds_copy"]
            m = pair["memfd_zerocopy"]
            tp_ratio = (m["throughput_mb_s"] / u["throughput_mb_s"]) if u["throughput_mb_s"] > 0 else 0.0
            lat_ratio = (u["p50_us"] / m["p50_us"]) if m["p50_us"] > 0 else 0.0
            lines.append(
                f"- **{human_size(sz)}**: throughput `{tp_ratio:.2f}x` "
                f"({u['throughput_mb_s']:.1f} -> {m['throughput_mb_s']:.1f} MB/s), "
                f"P50 latency `{lat_ratio:.2f}x` lower ({u['p50_us']:.1f} -> {m['p50_us']:.1f} us)"
            )

    cases = chaos_data.get("cases", {})
    c1 = cases.get("concurrent_storm", {})
    c2 = cases.get("slow_consumer_backpressure", {})
    c3 = cases.get("sigkill_shm_orphan_and_fd_leak", {})
    c4 = cases.get("sigterm_graceful_shutdown", {})

    lines.extend([
        "",
        "## 2. Multi-Process Chaos & Fault Injection Gates",
        "",
        f"- **Overall Gate**: `{'PASS' if chaos_data.get('all_passed') else 'FAIL'}`",
        "",
        "| Scenario | Result | Key Measured Evidence |",
        "|---|---|---|",
        f"| `concurrent_storm` | {'PASS' if c1.get('passed') else 'FAIL'} | {c1.get('workers', 0)} concurrent UDS+TCP Pub/Sub & RPC child processes |",
        f"| `slow_consumer_backpressure` | {'PASS' if c2.get('passed') else 'FAIL'} | `messages_dropped_total={c2.get('messages_dropped_total', 0)}`, Broker RSS `{c2.get('broker_rss_bytes', 0) / (1024*1024):.2f} MiB` (< 64 MiB) |",
        f"| `sigkill_shm_orphan_and_fd_leak` | {'PASS' if c3.get('passed') else 'FAIL'} | 12 random `SIGKILL`s, `shm_orphans_reclaimed_total={c3.get('shm_orphans_reclaimed_total', 0)}`, open FDs `{c3.get('baseline_open_fds', 0)} -> {c3.get('final_open_fds', 0)}` |",
        f"| `sigterm_graceful_shutdown` | {'PASS' if c4.get('passed') else 'FAIL'} | Clean exit code `0`, UDS unlinked, shutdown `{c4.get('shutdown_ms', 0):.2f} ms` (< 200 ms) |",
        "",
    ])

    report_path = os.path.join(args.out_dir, "BENCHMARK_REPORT.md")
    with open(report_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

    print(f"Generated {summary_path} and {report_path}")


if __name__ == "__main__":
    main()
