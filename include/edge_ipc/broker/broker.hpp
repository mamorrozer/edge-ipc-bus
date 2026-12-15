#pragma once

#include "edge_ipc/broker/metrics.hpp"
#include "edge_ipc/broker/topic_router.hpp"
#include "edge_ipc/common/noncopyable.hpp"
#include "edge_ipc/common/status.hpp"
#include "edge_ipc/reactor/event_loop.hpp"
#include "edge_ipc/reactor/transport.hpp"
#include "edge_ipc/shm/shm_pool.hpp"

#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace edge_ipc {

enum class SlowConsumerPolicy : uint8_t {
    kDropOldest = 0,
    kDisconnect = 1,
};

struct BrokerOptions {
    std::string uds_path;
    bool enable_tcp{false};
    std::string tcp_host{"127.0.0.1"};
    uint16_t tcp_port{0};

    bool enable_metrics_http{false};
    std::string metrics_host{"127.0.0.1"};
    uint16_t metrics_port{0};

    SlowConsumerPolicy slow_policy{SlowConsumerPolicy::kDropOldest};
    size_t write_high_watermark{1024U * 1024U};
    size_t write_low_watermark{256U * 1024U};
    size_t max_outbound_bytes{8U * 1024U * 1024U};
    size_t max_pending_pubsub{64};

    int64_t heartbeat_timeout_ms{5000};
    int64_t orphan_scan_ms{250};
};

class Broker : public NonCopyable {
public:
    explicit Broker(EventLoop* loop, BrokerOptions opts = {});
    ~Broker();

    Status start();
    void stop();

    uint16_t tcp_port() const noexcept {
        return tcp_listener_ ? tcp_listener_->bound_port() : 0;
    }
    uint16_t metrics_port() const noexcept {
        return metrics_listener_ ? metrics_listener_->bound_port() : 0;
    }
    const BrokerMetrics& metrics() const noexcept { return metrics_; }

private:
    struct QueuedPubSub {
        FrameType type{FrameType::kPublish};
        uint16_t flags{kFlagNone};
        std::vector<uint8_t> payload;
        std::string topic;
        bool is_shm{false};
        uint64_t pool_id{0};
        uint32_t slot_idx{0};
        uint32_t generation{0};
    };

    struct PeerState {
        uint64_t id{0};
        std::string name;
        int32_t pid{0};
        std::shared_ptr<Connection> conn;
        int64_t last_seen_ns{0};
        std::unordered_set<uint64_t> attached_pools;
        std::unordered_set<std::string> registered_rpcs;
        std::deque<QueuedPubSub> pubsub_queue;
        bool closing{false};
    };

    struct PendingRpc {
        uint64_t broker_req_id{0};
        uint64_t caller_peer_id{0};
        uint64_t caller_req_id{0};
        uint64_t handler_peer_id{0};
        TimerId timer_id{0};
    };

    struct PoolEntry {
        uint64_t pool_id{0};
        uint64_t owner_peer_id{0};
        std::shared_ptr<ShmPool> pool;
    };

    void on_accept_ipc(UniqueFd fd, bool is_uds);
    void on_accept_http(UniqueFd fd);
    void on_frame(uint64_t peer_id, Frame&& frame, UniqueFd attached_fd);
    void on_peer_close(uint64_t peer_id, const Status& reason);
    void on_low_watermark(uint64_t peer_id);

    void handle_hello(PeerState& peer, const Frame& frame);
    void handle_subscribe(PeerState& peer, const Frame& frame, bool unsub);
    void handle_publish(PeerState& peer, const Frame& frame);
    void handle_shm_register(PeerState& peer, const Frame& frame, UniqueFd fd);
    void handle_shm_publish(PeerState& peer, const Frame& frame);
    void handle_rpc_register(PeerState& peer, const Frame& frame);
    void handle_rpc_req(PeerState& peer, const Frame& frame);
    void handle_rpc_resp(PeerState& peer, const Frame& frame);
    void handle_admin_req(PeerState& peer, const Frame& frame);

    void enqueue_pubsub(PeerState& sub, QueuedPubSub msg);
    void flush_pubsub_queue(PeerState& sub);
    void ensure_shm_attached(PeerState& sub, const PoolEntry& entry);
    void send_error(const std::shared_ptr<Connection>& conn,
                    uint64_t req_id,
                    ErrorCode code,
                    const std::string& msg);

    void on_heartbeat_scan();
    void on_orphan_scan();
    void cleanup_unused_pools();

    EventLoop* loop_;
    BrokerOptions opts_;
    std::unique_ptr<Listener> uds_listener_;
    std::unique_ptr<Listener> tcp_listener_;
    std::unique_ptr<Listener> metrics_listener_;

    uint64_t next_peer_id_{1};
    uint64_t next_broker_req_id_{1};

    std::unordered_map<uint64_t, std::shared_ptr<PeerState>> peers_;
    std::unordered_map<std::string, uint64_t> rpc_handlers_;
    std::unordered_map<uint64_t, PendingRpc> pending_rpcs_;
    std::unordered_map<uint64_t, PoolEntry> shm_pools_;
    std::unordered_map<int, std::shared_ptr<void>> http_conns_;

    TopicRouter router_;
    BrokerMetrics metrics_;

    TimerId heartbeat_timer_{0};
    TimerId orphan_timer_{0};
    std::shared_ptr<std::atomic<bool>> alive_{std::make_shared<std::atomic<bool>>(true)};
    bool running_{false};
};

}  // namespace edge_ipc
