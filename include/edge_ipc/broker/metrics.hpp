#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>

namespace edge_ipc {

/// Process-wide broker metrics with Prometheus text exposition.
struct BrokerMetrics {
    std::atomic<uint64_t> connected_peers{0};
    std::atomic<uint64_t> active_shm_pools{0};
    std::atomic<uint64_t> messages_published_total{0};
    std::atomic<uint64_t> messages_dropped_total{0};
    std::atomic<uint64_t> shm_frames_published_total{0};
    std::atomic<uint64_t> shm_orphans_reclaimed_total{0};
    std::atomic<uint64_t> rpc_requests_total{0};
    std::atomic<uint64_t> rpc_timeouts_total{0};
    std::atomic<uint64_t> peer_evictions_total{0};

    static size_t query_open_fds() noexcept;
    static size_t query_rss_bytes() noexcept;

    std::string render_prometheus() const;
    std::string render_json() const;
};

}  // namespace edge_ipc
