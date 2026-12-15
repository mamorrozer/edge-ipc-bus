#include "edge_ipc/broker/metrics.hpp"

#include <cstdio>
#include <dirent.h>
#include <sstream>
#include <unistd.h>

namespace edge_ipc {

size_t BrokerMetrics::query_open_fds() noexcept {
    DIR* dir = ::opendir("/proc/self/fd");
    if (!dir) return 0;
    size_t count = 0;
    struct dirent* ent = nullptr;
    while ((ent = ::readdir(dir)) != nullptr) {
        if (ent->d_name[0] == '.') continue;
        ++count;
    }
    ::closedir(dir);
    return count;
}

size_t BrokerMetrics::query_rss_bytes() noexcept {
    FILE* fp = std::fopen("/proc/self/statm", "r");
    if (!fp) return 0;
    unsigned long size_pages = 0;
    unsigned long rss_pages = 0;
    int scanned = std::fscanf(fp, "%lu %lu", &size_pages, &rss_pages);
    std::fclose(fp);
    if (scanned != 2) return 0;
    const long page_size = ::sysconf(_SC_PAGESIZE);
    return static_cast<size_t>(rss_pages) * static_cast<size_t>(page_size > 0 ? page_size : 4096);
}

std::string BrokerMetrics::render_prometheus() const {
    const size_t open_fds = query_open_fds();
    const size_t rss_bytes = query_rss_bytes();

    std::ostringstream oss;
    oss << "# HELP edge_ipc_connected_peers Currently connected IPC peers\n"
        << "# TYPE edge_ipc_connected_peers gauge\n"
        << "edge_ipc_connected_peers " << connected_peers.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_active_shm_pools Active shared memory pools tracked by broker\n"
        << "# TYPE edge_ipc_active_shm_pools gauge\n"
        << "edge_ipc_active_shm_pools " << active_shm_pools.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_messages_published_total Total Pub/Sub messages published\n"
        << "# TYPE edge_ipc_messages_published_total counter\n"
        << "edge_ipc_messages_published_total " << messages_published_total.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_messages_dropped_total Total Pub/Sub messages dropped due to slow consumers\n"
        << "# TYPE edge_ipc_messages_dropped_total counter\n"
        << "edge_ipc_messages_dropped_total " << messages_dropped_total.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_shm_frames_published_total Total zero-copy SHM frames routed\n"
        << "# TYPE edge_ipc_shm_frames_published_total counter\n"
        << "edge_ipc_shm_frames_published_total " << shm_frames_published_total.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_shm_orphans_reclaimed_total Total SHM orphan slots reclaimed\n"
        << "# TYPE edge_ipc_shm_orphans_reclaimed_total counter\n"
        << "edge_ipc_shm_orphans_reclaimed_total " << shm_orphans_reclaimed_total.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_rpc_requests_total Total unary RPC requests routed\n"
        << "# TYPE edge_ipc_rpc_requests_total counter\n"
        << "edge_ipc_rpc_requests_total " << rpc_requests_total.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_rpc_timeouts_total Total unary RPC requests timed out\n"
        << "# TYPE edge_ipc_rpc_timeouts_total counter\n"
        << "edge_ipc_rpc_timeouts_total " << rpc_timeouts_total.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_peer_evictions_total Total peers evicted by heartbeat or slow-consumer policy\n"
        << "# TYPE edge_ipc_peer_evictions_total counter\n"
        << "edge_ipc_peer_evictions_total " << peer_evictions_total.load(std::memory_order_relaxed) << "\n"
        << "# HELP edge_ipc_open_fds Open file descriptors in broker process\n"
        << "# TYPE edge_ipc_open_fds gauge\n"
        << "edge_ipc_open_fds " << open_fds << "\n"
        << "# HELP edge_ipc_rss_bytes Resident set size of broker process in bytes\n"
        << "# TYPE edge_ipc_rss_bytes gauge\n"
        << "edge_ipc_rss_bytes " << rss_bytes << "\n";
    return oss.str();
}

std::string BrokerMetrics::render_json() const {
    const size_t open_fds = query_open_fds();
    const size_t rss_bytes = query_rss_bytes();

    std::ostringstream oss;
    oss << "{"
        << "\"connected_peers\":" << connected_peers.load(std::memory_order_relaxed) << ","
        << "\"active_shm_pools\":" << active_shm_pools.load(std::memory_order_relaxed) << ","
        << "\"messages_published_total\":" << messages_published_total.load(std::memory_order_relaxed) << ","
        << "\"messages_dropped_total\":" << messages_dropped_total.load(std::memory_order_relaxed) << ","
        << "\"shm_frames_published_total\":" << shm_frames_published_total.load(std::memory_order_relaxed) << ","
        << "\"shm_orphans_reclaimed_total\":" << shm_orphans_reclaimed_total.load(std::memory_order_relaxed) << ","
        << "\"rpc_requests_total\":" << rpc_requests_total.load(std::memory_order_relaxed) << ","
        << "\"rpc_timeouts_total\":" << rpc_timeouts_total.load(std::memory_order_relaxed) << ","
        << "\"peer_evictions_total\":" << peer_evictions_total.load(std::memory_order_relaxed) << ","
        << "\"open_fds\":" << open_fds << ","
        << "\"rss_bytes\":" << rss_bytes
        << "}";
    return oss.str();
}

}  // namespace edge_ipc
