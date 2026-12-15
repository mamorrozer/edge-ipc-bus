#include "edge_ipc/broker/client.hpp"
#include "edge_ipc/common/time.hpp"

#include <chrono>
#include <unistd.h>

namespace edge_ipc {

IpcClient::IpcClient() = default;

IpcClient::~IpcClient() {
    stop();
    disconnect();
}

Status IpcClient::connect_uds(const std::string& path, const std::string& client_name) {
    disconnect();
    auto fd_res = connect_uds_socket(path, true);
    if (!fd_res.is_ok()) {
        return fd_res.status();
    }
    conn_ = std::make_shared<Connection>(&loop_, std::move(fd_res.value()), true);
    conn_->set_frame_callback([this](const std::shared_ptr<Connection>&, Frame&& f, UniqueFd fd) {
        on_frame(std::move(f), std::move(fd));
    });
    conn_->set_close_callback([this](const std::shared_ptr<Connection>&, const Status& st) {
        on_close(st);
    });
    conn_->start();
    return perform_hello(client_name);
}

Status IpcClient::connect_tcp(const std::string& host, uint16_t port, const std::string& client_name) {
    disconnect();
    auto fd_res = connect_tcp_socket(host, port, true);
    if (!fd_res.is_ok()) {
        return fd_res.status();
    }
    conn_ = std::make_shared<Connection>(&loop_, std::move(fd_res.value()), false);
    conn_->set_frame_callback([this](const std::shared_ptr<Connection>&, Frame&& f, UniqueFd fd) {
        on_frame(std::move(f), std::move(fd));
    });
    conn_->set_close_callback([this](const std::shared_ptr<Connection>&, const Status& st) {
        on_close(st);
    });
    conn_->start();
    return perform_hello(client_name);
}

void IpcClient::disconnect() {
    if (conn_) {
        auto c = conn_;
        if (async_running_.load(std::memory_order_acquire)) {
            std::promise<void> done;
            auto fut = done.get_future();
            loop_.queue_in_loop([c, &done]() {
                c->close(Status::ok());
                done.set_value();
            });
            fut.wait_for(std::chrono::milliseconds(500));
        } else {
            c->close(Status::ok());
        }
        conn_.reset();
    }
    peer_id_.store(0, std::memory_order_release);
    attached_pools_.clear();
}

void IpcClient::start_async() {
    if (async_running_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    loop_.reset_stop();
    worker_ = std::thread([this]() { loop_.run(); });
}

void IpcClient::stop() {
    if (!async_running_.exchange(false, std::memory_order_acq_rel)) {
        return;
    }
    loop_.stop();
    if (worker_.joinable()) {
        worker_.join();
    }
}

void IpcClient::poll_once(int timeout_ms) {
    loop_.poll_once(timeout_ms);
}

Status IpcClient::perform_hello(const std::string& client_name) {
    auto p = std::make_shared<std::promise<Result<uint64_t>>>();
    auto fut = p->get_future();
    {
        std::lock_guard<std::mutex> lock(waiters_mtx_);
        hello_waiter_ = p;
    }

    std::vector<uint8_t> payload;
    write_str_u16(payload, client_name);
    write_u32_le(payload, static_cast<uint32_t>(::getpid()));

    const uint64_t rid = next_req_id();
    Status st = conn_->send_frame(FrameType::kHello, kFlagNone, rid, payload);
    if (!st.is_ok()) {
        std::lock_guard<std::mutex> lock(waiters_mtx_);
        hello_waiter_.reset();
        return st;
    }

    const int64_t deadline = monotonic_ms() + 2000;
    while (fut.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) {
        if (monotonic_ms() >= deadline) {
            std::lock_guard<std::mutex> lock(waiters_mtx_);
            hello_waiter_.reset();
            return Status::error(ErrorCode::kTimeout, "hello timeout");
        }
        loop_.poll_once(10);
        if (!conn_ || conn_->is_closed()) {
            return Status::error(ErrorCode::kPeerDisconnected, "disconnected during hello");
        }
    }
    auto res = fut.get();
    if (!res.is_ok()) return res.status();
    peer_id_.store(res.value(), std::memory_order_release);
    return Status::ok();
}

Status IpcClient::subscribe(const std::string& pattern) {
    if (!conn_) return Status::error(ErrorCode::kPeerDisconnected, "not connected");
    std::vector<uint8_t> payload;
    write_str_u16(payload, pattern);
    const uint64_t rid = next_req_id();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> done;
        auto fut = done.get_future();
        loop_.run_in_loop([this, rid, payload = std::move(payload), &done]() mutable {
            done.set_value(conn_ ? conn_->send_frame(FrameType::kSubscribe, kFlagNone, rid, payload)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        return fut.get();
    }
    return conn_->send_frame(FrameType::kSubscribe, kFlagNone, rid, payload);
}

Status IpcClient::unsubscribe(const std::string& pattern) {
    if (!conn_) return Status::error(ErrorCode::kPeerDisconnected, "not connected");
    std::vector<uint8_t> payload;
    write_str_u16(payload, pattern);
    const uint64_t rid = next_req_id();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> done;
        auto fut = done.get_future();
        loop_.run_in_loop([this, rid, payload = std::move(payload), &done]() mutable {
            done.set_value(conn_ ? conn_->send_frame(FrameType::kUnsubscribe, kFlagNone, rid, payload)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        return fut.get();
    }
    return conn_->send_frame(FrameType::kUnsubscribe, kFlagNone, rid, payload);
}

Status IpcClient::publish(const std::string& topic, const void* data, uint32_t len) {
    if (!conn_) return Status::error(ErrorCode::kPeerDisconnected, "not connected");
    std::vector<uint8_t> payload;
    write_str_u16(payload, topic);
    write_bytes_u32(payload, data, len);
    const uint64_t rid = next_req_id();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> done;
        auto fut = done.get_future();
        loop_.run_in_loop([this, rid, payload = std::move(payload), &done]() mutable {
            done.set_value(conn_ ? conn_->send_frame(FrameType::kPublish, kFlagNone, rid, payload)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        return fut.get();
    }
    return conn_->send_frame(FrameType::kPublish, kFlagNone, rid, payload);
}

Status IpcClient::register_shm_pool(uint64_t pool_id, const std::shared_ptr<ShmPool>& pool) {
    if (!conn_ || !pool) return Status::error(ErrorCode::kInvalidArgument, "invalid conn or pool");
    std::vector<uint8_t> payload;
    write_u64_le(payload, pool_id);
    write_u32_le(payload, pool->slot_count());
    write_u32_le(payload, pool->slot_size());
    const uint64_t rid = next_req_id();
    int fd = pool->fd();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> done;
        auto fut = done.get_future();
        loop_.run_in_loop([this, rid, payload = std::move(payload), fd, &done]() mutable {
            done.set_value(conn_ ? conn_->send_frame(FrameType::kShmRegister, kFlagHasFd, rid, payload, fd)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        return fut.get();
    }
    return conn_->send_frame(FrameType::kShmRegister, kFlagHasFd, rid, payload, fd);
}

Status IpcClient::publish_shm(uint64_t pool_id,
                              const std::string& topic,
                              uint32_t slot_idx,
                              uint32_t generation,
                              uint32_t payload_len,
                              uint32_t payload_crc32) {
    if (!conn_) return Status::error(ErrorCode::kPeerDisconnected, "not connected");
    std::vector<uint8_t> payload;
    write_u64_le(payload, pool_id);
    write_u32_le(payload, slot_idx);
    write_u32_le(payload, generation);
    write_u32_le(payload, payload_len);
    write_u32_le(payload, payload_crc32);
    write_str_u16(payload, topic);
    const uint64_t rid = next_req_id();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> done;
        auto fut = done.get_future();
        loop_.run_in_loop([this, rid, payload = std::move(payload), &done]() mutable {
            done.set_value(conn_ ? conn_->send_frame(FrameType::kShmPublish, kFlagZeroCopy, rid, payload)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        return fut.get();
    }
    return conn_->send_frame(FrameType::kShmPublish, kFlagZeroCopy, rid, payload);
}

Status IpcClient::register_rpc(const std::string& method, RpcHandler handler) {
    if (!conn_) return Status::error(ErrorCode::kPeerDisconnected, "not connected");
    std::vector<uint8_t> payload;
    write_str_u16(payload, method);
    const uint64_t rid = next_req_id();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> done;
        auto fut = done.get_future();
        loop_.run_in_loop([this, method, handler = std::move(handler), rid,
                           payload = std::move(payload), &done]() mutable {
            rpc_handlers_[method] = std::move(handler);
            done.set_value(conn_ ? conn_->send_frame(FrameType::kRpcRegister, kFlagNone, rid, payload)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        return fut.get();
    }
    rpc_handlers_[method] = std::move(handler);
    return conn_->send_frame(FrameType::kRpcRegister, kFlagNone, rid, payload);
}

Result<std::vector<uint8_t>> IpcClient::call_rpc(const std::string& method,
                                                 const std::vector<uint8_t>& req,
                                                 uint32_t timeout_ms) {
    if (!conn_) return Status::error(ErrorCode::kPeerDisconnected, "not connected");
    const uint64_t rid = next_req_id();
    auto waiter = std::make_shared<RpcResultWaiter>();
    auto fut = waiter->promise.get_future();
    {
        std::lock_guard<std::mutex> lock(waiters_mtx_);
        rpc_waiters_[rid] = waiter;
    }

    std::vector<uint8_t> payload;
    write_str_u16(payload, method);
    write_u32_le(payload, timeout_ms);
    write_bytes_u32(payload, req.empty() ? nullptr : req.data(), static_cast<uint32_t>(req.size()));

    Status send_st = Status::ok();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> sent;
        auto sfut = sent.get_future();
        loop_.run_in_loop([this, rid, payload = std::move(payload), &sent]() mutable {
            sent.set_value(conn_ ? conn_->send_frame(FrameType::kRpcReq, kFlagNone, rid, payload)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        send_st = sfut.get();
    } else {
        send_st = conn_->send_frame(FrameType::kRpcReq, kFlagNone, rid, payload);
    }

    if (!send_st.is_ok()) {
        std::lock_guard<std::mutex> lock(waiters_mtx_);
        rpc_waiters_.erase(rid);
        return send_st;
    }

    const int64_t wait_ms = timeout_ms > 0 ? static_cast<int64_t>(timeout_ms) + 500 : 2500;
    if (async_running_.load(std::memory_order_acquire)) {
        if (fut.wait_for(std::chrono::milliseconds(wait_ms)) != std::future_status::ready) {
            std::lock_guard<std::mutex> lock(waiters_mtx_);
            rpc_waiters_.erase(rid);
            return Status::error(ErrorCode::kTimeout, "client rpc timeout");
        }
        return fut.get();
    }

    const int64_t deadline = monotonic_ms() + wait_ms;
    while (fut.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) {
        if (monotonic_ms() >= deadline) {
            std::lock_guard<std::mutex> lock(waiters_mtx_);
            rpc_waiters_.erase(rid);
            return Status::error(ErrorCode::kTimeout, "client rpc timeout");
        }
        loop_.poll_once(10);
    }
    return fut.get();
}

Status IpcClient::send_heartbeat() {
    if (!conn_) return Status::error(ErrorCode::kPeerDisconnected, "not connected");
    const uint64_t rid = next_req_id();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> done;
        auto fut = done.get_future();
        loop_.run_in_loop([this, rid, &done]() {
            done.set_value(conn_ ? conn_->send_frame(FrameType::kHeartbeat, kFlagNone, rid, nullptr, 0)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        return fut.get();
    }
    return conn_->send_frame(FrameType::kHeartbeat, kFlagNone, rid, nullptr, 0);
}

Result<std::string> IpcClient::admin_query(const std::string& command, uint32_t timeout_ms) {
    if (!conn_) return Status::error(ErrorCode::kPeerDisconnected, "not connected");
    const uint64_t rid = next_req_id();
    auto waiter = std::make_shared<AdminWaiter>();
    auto fut = waiter->promise.get_future();
    {
        std::lock_guard<std::mutex> lock(waiters_mtx_);
        admin_waiters_[rid] = waiter;
    }

    std::vector<uint8_t> payload;
    write_str_u16(payload, command);

    Status send_st = Status::ok();
    if (async_running_.load(std::memory_order_acquire)) {
        std::promise<Status> sent;
        auto sfut = sent.get_future();
        loop_.run_in_loop([this, rid, payload = std::move(payload), &sent]() mutable {
            sent.set_value(conn_ ? conn_->send_frame(FrameType::kAdminReq, kFlagNone, rid, payload)
                                 : Status::error(ErrorCode::kPeerDisconnected, "closed"));
        });
        send_st = sfut.get();
    } else {
        send_st = conn_->send_frame(FrameType::kAdminReq, kFlagNone, rid, payload);
    }

    if (!send_st.is_ok()) {
        std::lock_guard<std::mutex> lock(waiters_mtx_);
        admin_waiters_.erase(rid);
        return send_st;
    }

    if (async_running_.load(std::memory_order_acquire)) {
        if (fut.wait_for(std::chrono::milliseconds(timeout_ms)) != std::future_status::ready) {
            std::lock_guard<std::mutex> lock(waiters_mtx_);
            admin_waiters_.erase(rid);
            return Status::error(ErrorCode::kTimeout, "admin query timeout");
        }
        return fut.get();
    }

    const int64_t deadline = monotonic_ms() + static_cast<int64_t>(timeout_ms);
    while (fut.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) {
        if (monotonic_ms() >= deadline) {
            std::lock_guard<std::mutex> lock(waiters_mtx_);
            admin_waiters_.erase(rid);
            return Status::error(ErrorCode::kTimeout, "admin query timeout");
        }
        loop_.poll_once(10);
    }
    return fut.get();
}

void IpcClient::on_frame(Frame&& frame, UniqueFd fd) {
    switch (frame.header.type) {
        case FrameType::kHelloAck: {
            const uint8_t* p = frame.payload.data();
            size_t rem = frame.payload.size();
            uint64_t pid = 0;
            std::shared_ptr<std::promise<Result<uint64_t>>> w;
            {
                std::lock_guard<std::mutex> lock(waiters_mtx_);
                w = std::move(hello_waiter_);
            }
            if (w) {
                if (read_u64_le(p, rem, pid)) {
                    w->set_value(pid);
                } else {
                    w->set_value(Status::error(ErrorCode::kProtocolError, "bad hello ack"));
                }
            }
            break;
        }
        case FrameType::kPublish: {
            const uint8_t* p = frame.payload.data();
            size_t rem = frame.payload.size();
            std::string topic;
            uint32_t len = 0;
            if (read_str_u16(p, rem, topic) && read_u32_le(p, rem, len) && rem >= len) {
                if (on_message_) {
                    on_message_(topic, p, len);
                }
            }
            break;
        }
        case FrameType::kShmAttach: {
            const uint8_t* p = frame.payload.data();
            size_t rem = frame.payload.size();
            uint64_t pool_id = 0;
            if (fd.valid() && read_u64_le(p, rem, pool_id)) {
                auto pool_res = ShmPool::attach(std::move(fd));
                if (pool_res.is_ok()) {
                    attached_pools_[pool_id] = std::move(pool_res.value());
                }
            }
            break;
        }
        case FrameType::kShmNotify: {
            const uint8_t* p = frame.payload.data();
            size_t rem = frame.payload.size();
            uint64_t pool_id = 0;
            uint32_t slot_idx = 0, gen = 0, payload_len = 0, payload_crc = 0;
            std::string topic;
            if (read_u64_le(p, rem, pool_id) && read_u32_le(p, rem, slot_idx) &&
                read_u32_le(p, rem, gen) && read_u32_le(p, rem, payload_len) &&
                read_u32_le(p, rem, payload_crc) && read_str_u16(p, rem, topic)) {
                auto pit = attached_pools_.find(pool_id);
                if (pit != attached_pools_.end()) {
                    auto rl = pit->second->acquire_read(slot_idx, gen);
                    if (rl.is_ok()) {
                        if (on_message_) {
                            on_message_(topic, rl.value().data, rl.value().len);
                        }
                        pit->second->release_read(rl.value());
                    }
                }
            }
            break;
        }
        case FrameType::kRpcReq: {
            const uint8_t* p = frame.payload.data();
            size_t rem = frame.payload.size();
            std::string method;
            uint32_t timeout_ms = 0;
            std::vector<uint8_t> body;
            if (!read_str_u16(p, rem, method) || !read_u32_le(p, rem, timeout_ms) ||
                !read_bytes_u32(p, rem, body)) {
                break;
            }
            std::vector<uint8_t> resp;
            auto hit = rpc_handlers_.find(method);
            if (hit == rpc_handlers_.end()) {
                write_u16_le(resp, static_cast<uint16_t>(ErrorCode::kNotFound));
                write_str_u16(resp, "handler not found");
                write_bytes_u32(resp, nullptr, 0);
            } else {
                auto r = hit->second(body);
                if (r.is_ok()) {
                    write_u16_le(resp, static_cast<uint16_t>(ErrorCode::kOk));
                    write_str_u16(resp, "");
                    write_bytes_u32(resp, r.value().empty() ? nullptr : r.value().data(),
                                    static_cast<uint32_t>(r.value().size()));
                } else {
                    write_u16_le(resp, static_cast<uint16_t>(r.status().code()));
                    write_str_u16(resp, r.status().message());
                    write_bytes_u32(resp, nullptr, 0);
                }
            }
            if (conn_ && !conn_->is_closed()) {
                conn_->send_frame(FrameType::kRpcResp, kFlagNone, frame.header.req_id, resp);
            }
            break;
        }
        case FrameType::kRpcResp: {
            std::shared_ptr<RpcResultWaiter> w;
            {
                std::lock_guard<std::mutex> lock(waiters_mtx_);
                auto it = rpc_waiters_.find(frame.header.req_id);
                if (it != rpc_waiters_.end()) {
                    w = std::move(it->second);
                    rpc_waiters_.erase(it);
                }
            }
            if (!w) break;
            const uint8_t* p = frame.payload.data();
            size_t rem = frame.payload.size();
            uint16_t raw_code = 0;
            std::string err_msg;
            std::vector<uint8_t> body;
            if (!read_u16_le(p, rem, raw_code) || !read_str_u16(p, rem, err_msg) ||
                !read_bytes_u32(p, rem, body)) {
                w->promise.set_value(Status::error(ErrorCode::kProtocolError, "bad rpc resp"));
                break;
            }
            const auto code = static_cast<ErrorCode>(raw_code);
            if (code == ErrorCode::kOk) {
                w->promise.set_value(std::move(body));
            } else {
                w->promise.set_value(Status::error(code, std::move(err_msg)));
            }
            break;
        }
        case FrameType::kAdminResp: {
            std::shared_ptr<AdminWaiter> w;
            {
                std::lock_guard<std::mutex> lock(waiters_mtx_);
                auto it = admin_waiters_.find(frame.header.req_id);
                if (it != admin_waiters_.end()) {
                    w = std::move(it->second);
                    admin_waiters_.erase(it);
                }
            }
            if (!w) break;
            const uint8_t* p = frame.payload.data();
            size_t rem = frame.payload.size();
            uint16_t raw_code = 0;
            std::vector<uint8_t> body;
            if (!read_u16_le(p, rem, raw_code) || !read_bytes_u32(p, rem, body)) {
                w->promise.set_value(Status::error(ErrorCode::kProtocolError, "bad admin resp"));
                break;
            }
            std::string text(body.begin(), body.end());
            const auto code = static_cast<ErrorCode>(raw_code);
            if (code == ErrorCode::kOk) {
                w->promise.set_value(std::move(text));
            } else {
                w->promise.set_value(Status::error(code, std::move(text)));
            }
            break;
        }
        default:
            break;
    }
}

void IpcClient::on_close(const Status& st) {
    {
        std::lock_guard<std::mutex> lock(waiters_mtx_);
        if (hello_waiter_) {
            hello_waiter_->set_value(Status::error(ErrorCode::kPeerDisconnected, st.message()));
            hello_waiter_.reset();
        }
        for (auto& kv : rpc_waiters_) {
            kv.second->promise.set_value(Status::error(ErrorCode::kPeerDisconnected, st.message()));
        }
        rpc_waiters_.clear();
        for (auto& kv : admin_waiters_) {
            kv.second->promise.set_value(Status::error(ErrorCode::kPeerDisconnected, st.message()));
        }
        admin_waiters_.clear();
    }
    if (on_disconnect_) {
        on_disconnect_(st);
    }
}

}  // namespace edge_ipc
