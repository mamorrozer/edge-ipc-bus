#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

JOBS="${JOBS:-$(nproc)}"

echo "=== [1/5] Release Build & CTest ==="
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release -j"$JOBS"
ctest --test-dir build-release --output-on-failure --timeout 30

echo "=== [2/5] Sanitizers (ASan+UBSan & TSan) ==="
bash scripts/run_sanitizers.sh all

echo "=== [3/5] Multi-Process Chaos Suite ==="
mkdir -p evidence/latest
./build-release/chaos_suite --bin-dir ./build-release --json-out evidence/latest/chaos.json

echo "=== [4/5] Quantitative Benchmark (UDS Copy vs memfd Zero-Copy) ==="
./build-release/bench_ipc --bin-dir ./build-release --json-out evidence/latest/bench.json

echo "=== [5/5] Generating Evidence Report ==="
python3 scripts/generate_report.py \
    --bench-json evidence/latest/bench.json \
    --chaos-json evidence/latest/chaos.json \
    --out-dir evidence/latest \
    --asan-status PASS \
    --tsan-status PASS

rm -f evidence/latest/chaos.json evidence/latest/bench.json
echo "=== ALL GATES PASSED ==="
