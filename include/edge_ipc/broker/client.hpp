#pragma once

#include "edge_ipc/common/noncopyable.hpp"
#include "edge_ipc/common/status.hpp"
#include "edge_ipc/reactor/event_loop.hpp"
#include "edge_ipc/reactor/transport.hpp"
#include "edge_ipc/shm/shm_pool.hpp"

#include <atomic>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace edge_ipc {

class IpcClient : public NonCopyable {
public:
    using MessageCallback = std::function<void(const std::string& topic, const uint8_t* data, size_t len)>;
    using RpcHandler = std::function<Result<std::vector<uint8_t>>(const std::vector<uint8_t>& req)>;
    using DisconnectCallback = std::function<void(const Status&)>;

    IpcClient();
    ~IpcClient();

    Status connect_uds(const std::string& path, const std::string& client_name = "client");
    Status connect_tcp(const std::string& host, uint16_t port, const std::string& client_name = "client");
    void disconnect();

    bool is_connected() const noexcept {
        return conn_ && !conn_->is_closed();
    }
    uint64_t peer_id() const noexcept { return peer_id_.load(std::memory_order_acquire); }

    /// Starts background EventLoop thread.
    void start_async();
    /// Stops background EventLoop thread.
    void stop();
    /// Single-threaded event pump when not using start_async().
    void poll_once(int timeout_ms = 0);

    void set_message_callback(MessageCallback cb) { on_message_ = std::move(cb); }
    void set_disconnect_callback(DisconnectCallback cb) { on_disconnect_ = std::move(cb); }

    Status subscribe(const std::string& pattern);
    Status unsubscribe(const std::string& pattern);
    Status publish(const std::string& topic, const void* data, uint32_t len);
    Status publish(const std::string& topic, const std::string& data) {
        return publish(topic, data.data(), static_cast<uint32_t>(data.size()));
    }

    /// Registers a producer-owned ShmPool with the broker (transfers memfd via SCM_RIGHTS).
    Status register_shm_pool(uint64_t pool_id, const std::shared_ptr<ShmPool>& pool);

    /// Publishes an already-committed SHM slot zero-copy to `topic`.
    Status publish_shm(uint64_t pool_id,
                       const std::string& topic,
                       uint32_t slot_idx,
                       uint32_t generation,
                       uint32_t payload_len,
                       uint32_t payload_crc32 = 0);

    Status register_rpc(const std::string& method, RpcHandler handler);
    Result<std::vector<uint8_t>> call_rpc(const std::string& method,
                                          const std::vector<uint8_t>& req,
                                          uint32_t timeout_ms = 2000);

    Status send_heartbeat();
    Result<std::string> admin_query(const std::string& command, uint32_t timeout_ms = 2000);

private:
    struct RpcResultWaiter {
        std::promise<Result<std::vector<uint8_t>>> promise;
    };
    struct AdminWaiter {
        std::promise<Result<std::string>> promise;
    };

    Status perform_hello(const std::string& client_name);
    void on_frame(Frame&& frame, UniqueFd fd);
    void on_close(const Status& st);
    uint64_t next_req_id() noexcept { return next_req_id_.fetch_add(1, std::memory_order_relaxed); }

    EventLoop loop_;
    std::shared_ptr<Connection> conn_;
    std::atomic<uint64_t> peer_id_{0};
    std::atomic<uint64_t> next_req_id_{1};

    std::atomic<bool> async_running_{false};
    std::thread worker_;

    MessageCallback on_message_;
    DisconnectCallback on_disconnect_;
    std::unordered_map<std::string, RpcHandler> rpc_handlers_;
    std::unordered_map<uint64_t, std::shared_ptr<ShmPool>> attached_pools_;

    std::mutex waiters_mtx_;
    std::unordered_map<uint64_t, std::shared_ptr<RpcResultWaiter>> rpc_waiters_;
    std::unordered_map<uint64_t, std::shared_ptr<AdminWaiter>> admin_waiters_;
    std::shared_ptr<std::promise<Result<uint64_t>>> hello_waiter_;
};

}  // namespace edge_ipc
