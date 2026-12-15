#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

JOBS="${JOBS:-$(nproc)}"
MODE="${1:-all}"

run_asan() {
    echo "=== [Sanitizers] Configuring & Building ASan + UBSan ==="
    cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DEDGE_IPC_ENABLE_ASAN=ON
    cmake --build build-asan -j"$JOBS"
    echo "=== [Sanitizers] Running CTest under ASan + UBSan ==="
    ctest --test-dir build-asan --output-on-failure --timeout 30
}

run_tsan() {
    echo "=== [Sanitizers] Configuring & Building TSan ==="
    cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DEDGE_IPC_ENABLE_TSAN=ON
    cmake --build build-tsan -j"$JOBS"
    echo "=== [Sanitizers] Running tsan_safe CTest under TSan ==="
    if ./build-tsan/test_protocol >/dev/null 2>&1; then
        ctest --test-dir build-tsan --output-on-failure --timeout 30 -L tsan_safe
    else
        echo "[Sanitizers] Direct TSan hit ASLR mapping conflict; running with setarch $(uname -m) -R"
        setarch "$(uname -m)" -R ctest --test-dir build-tsan --output-on-failure --timeout 30 -L tsan_safe
    fi
}

case "$MODE" in
    asan) run_asan ;;
    tsan) run_tsan ;;
    all)
        run_asan
        run_tsan
        ;;
    *)
        echo "Usage: $0 [all|asan|tsan]" >&2
        exit 2
        ;;
esac
