#pragma once

#include <cstdint>
#include <ctime>

namespace edge_ipc {

/// Returns monotonic steady clock timestamp in nanoseconds (CLOCK_MONOTONIC).
inline int64_t steady_ns() noexcept {
    struct timespec ts {};
    ::clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<int64_t>(ts.tv_sec) * 1000000000LL +
           static_cast<int64_t>(ts.tv_nsec);
}

/// Returns monotonic steady clock timestamp in milliseconds.
inline int64_t monotonic_ms() noexcept {
    return steady_ns() / 1000000LL;
}

}  // namespace edge_ipc
