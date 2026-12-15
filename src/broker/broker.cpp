#include "edge_ipc/broker/broker.hpp"
#include "edge_ipc/common/logger.hpp"
#include "edge_ipc/common/time.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <sstream>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace edge_ipc {
namespace {

struct HttpConn {
    EventLoop* loop{nullptr};
    UniqueFd fd;
    std::string req;
    bool closed{false};
    std::shared_ptr<std::atomic<bool>> alive;
    std::unordered_map<int, std::shared_ptr<void>>* http_conns{nullptr};
    const BrokerMetrics* metrics{nullptr};
};

void close_http_conn(const std::shared_ptr<HttpConn>& hc) {
    if (hc->closed) return;
    hc->closed = true;
    const int raw = hc->fd.get();
    if (raw >= 0 && hc->loop) {
        hc->loop->remove_fd(raw);
    }
    hc->fd.reset();
    if (hc->alive && hc->alive->load(std::memory_order_acquire) && hc->http_conns) {
        hc->http_conns->erase(raw);
    }
}

void handle_http_io(const std::shared_ptr<HttpConn>& hc) {
    if (hc->closed || !hc->alive || !hc->alive->load(std::memory_order_acquire)) {
        return;
    }
    char buf[2048];
    for (;;) {
        ssize_t n = ::recv(hc->fd.get(), buf, sizeof(buf), 0);
        if (n > 0) {
            hc->req.append(buf, static_cast<size_t>(n));
            if (hc->req.size() > 8192) {
                close_http_conn(hc);
                return;
            }
            if (hc->req.find("\r\n\r\n") != std::string::npos) {
                std::string body;
                std::string status_line = "HTTP/1.1 200 OK\r\n";
                std::string content_type = "text/plain; version=0.0.4\r\n";

                if (hc->req.rfind("GET /metrics", 0) == 0) {
                    body = hc->metrics->render_prometheus();
                } else if (hc->req.rfind("GET /healthz", 0) == 0) {
                    content_type = "application/json\r\n";
                    body = "{\"status\":\"ok\"}\n";
                } else {
                    status_line = "HTTP/1.1 404 Not Found\r\n";
                    body = "not found\n";
                }

                std::ostringstream resp;
                resp << status_line
                     << "Content-Type: " << content_type
                     << "Content-Length: " << body.size() << "\r\n"
                     << "Connection: close\r\n\r\n"
                     << body;
                const std::string out = resp.str();
                size_t off = 0;
                while (off < out.size()) {
                    ssize_t w = ::send(hc->fd.get(), out.data() + off, out.size() - off, MSG_NOSIGNAL);
                    if (w > 0) {
                        off += static_cast<size_t>(w);
                    } else if (w < 0 && errno == EINTR) {
                        continue;
                    } else {
                        break;
                    }
                }
                close_http_conn(hc);
                return;
            }
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)) {
            close_http_conn(hc);
            return;
        } else {
            break;
        }
    }
}

}  // namespace

Broker::Broker(EventLoop* loop, BrokerOptions opts)
    : loop_(loop), opts_(std::move(opts)) {}

Broker::~Broker() {
    stop();
}

Status Broker::start() {
    if (running_) return Status::ok();

    if (!opts_.uds_path.empty()) {
        uds_listener_ = std::make_unique<Listener>(
            loop_, [this](UniqueFd fd, bool is_uds) { on_accept_ipc(std::move(fd), is_uds); });
        Status st = uds_listener_->listen_uds(opts_.uds_path);
        if (!st.is_ok()) {
            stop();
            return st;
        }
    }

    if (opts_.enable_tcp) {
        tcp_listener_ = std::make_unique<Listener>(
            loop_, [this](UniqueFd fd, bool is_uds) { on_accept_ipc(std::move(fd), is_uds); });
        Status st = tcp_listener_->listen_tcp(opts_.tcp_host, opts_.tcp_port);
        if (!st.is_ok()) {
            stop();
            return st;
        }
    }

    if (opts_.enable_metrics_http) {
        metrics_listener_ = std::make_unique<Listener>(
            loop_, [this](UniqueFd fd, bool) { on_accept_http(std::move(fd)); });
        Status st = metrics_listener_->listen_tcp(opts_.metrics_host, opts_.metrics_port);
        if (!st.is_ok()) {
            stop();
            return st;
        }
    }

    if (opts_.heartbeat_timeout_ms > 0) {
        const int64_t interval = std::max<int64_t>(50, opts_.heartbeat_timeout_ms / 4);
        heartbeat_timer_ = loop_->run_every(interval, [this]() { on_heartbeat_scan(); });
    }
    if (opts_.orphan_scan_ms > 0) {
        orphan_timer_ = loop_->run_every(opts_.orphan_scan_ms, [this]() { on_orphan_scan(); });
    }

    alive_->store(true, std::memory_order_release);
    running_ = true;
    return Status::ok();
}

void Broker::stop() {
    if (!running_ && !uds_listener_ && !tcp_listener_ && !metrics_listener_) {
        return;
    }
    running_ = false;
    if (heartbeat_timer_ != 0) {
        loop_->cancel_timer(heartbeat_timer_);
        heartbeat_timer_ = 0;
    }
    if (orphan_timer_ != 0) {
        loop_->cancel_timer(orphan_timer_);
        orphan_timer_ = 0;
    }
    if (uds_listener_) {
        uds_listener_->stop();
        uds_listener_.reset();
    }
    if (tcp_listener_) {
        tcp_listener_->stop();
        tcp_listener_.reset();
    }
    if (metrics_listener_) {
        metrics_listener_->stop();
        metrics_listener_.reset();
    }

    alive_->store(false, std::memory_order_release);
    auto http_copy = std::move(http_conns_);
    http_conns_.clear();
    for (auto& kv : http_copy) {
        auto hc = std::static_pointer_cast<HttpConn>(kv.second);
        if (hc && !hc->closed) {
            hc->closed = true;
            if (hc->fd.valid()) {
                loop_->remove_fd(hc->fd.get());
            }
            hc->fd.reset();
        }
    }

    auto peers_copy = peers_;
    for (auto& kv : peers_copy) {
        if (kv.second && kv.second->conn && !kv.second->conn->is_closed()) {
            kv.second->conn->set_frame_callback(nullptr);
            kv.second->conn->set_close_callback(nullptr);
            kv.second->conn->set_low_watermark_callback(nullptr);
            kv.second->conn->close(Status::ok());
        }
    }
    peers_.clear();
    rpc_handlers_.clear();
    for (auto& kv : pending_rpcs_) {
        if (kv.second.timer_id != 0) {
            loop_->cancel_timer(kv.second.timer_id);
        }
    }
    pending_rpcs_.clear();
    shm_pools_.clear();
    metrics_.connected_peers.store(0, std::memory_order_relaxed);
    metrics_.active_shm_pools.store(0, std::memory_order_relaxed);
}

void Broker::on_accept_ipc(UniqueFd fd, bool is_uds) {
    ConnectionOptions copts;
    copts.write_high_watermark = opts_.write_high_watermark;
    copts.write_low_watermark = opts_.write_low_watermark;
    copts.max_outbound_bytes = opts_.max_outbound_bytes;

    auto conn = std::make_shared<Connection>(loop_, std::move(fd), is_uds, copts);
    auto peer = std::make_shared<PeerState>();
    peer->id = next_peer_id_++;
    peer->name = "peer-" + std::to_string(peer->id);
    peer->conn = conn;
    peer->last_seen_ns = steady_ns();

    const uint64_t pid = peer->id;
    peers_[pid] = peer;
    metrics_.connected_peers.store(peers_.size(), std::memory_order_relaxed);

    conn->set_frame_callback([this, pid](const std::shared_ptr<Connection>&, Frame&& f, UniqueFd afd) {
        on_frame(pid, std::move(f), std::move(afd));
    });
    conn->set_close_callback([this, pid](const std::shared_ptr<Connection>&, const Status& st) {
        on_peer_close(pid, st);
    });
    conn->set_low_watermark_callback([this, pid](const std::shared_ptr<Connection>&, size_t) {
        on_low_watermark(pid);
    });
    conn->start();
}

void Broker::on_accept_http(UniqueFd fd) {
    if (!running_ || http_conns_.size() >= 64) {
        return;
    }
    auto hc = std::make_shared<HttpConn>();
    hc->loop = loop_;
    hc->fd = std::move(fd);
    hc->alive = alive_;
    hc->http_conns = &http_conns_;
    hc->metrics = &metrics_;
    int raw = hc->fd.get();
    http_conns_[raw] = hc;
    if (!loop_->add_fd(raw, EPOLLIN | EPOLLRDHUP, [hc](uint32_t) {
            handle_http_io(hc);
        }).is_ok()) {
        hc->closed = true;
        hc->fd.reset();
        http_conns_.erase(raw);
    }
}

void Broker::on_frame(uint64_t peer_id, Frame&& frame, UniqueFd attached_fd) {
    auto it = peers_.find(peer_id);
    if (it == peers_.end()) return;
    auto peer_sp = it->second;
    PeerState& peer = *peer_sp;
    peer.last_seen_ns = steady_ns();

    switch (frame.header.type) {
        case FrameType::kHello:
            handle_hello(peer, frame);
            break;
        case FrameType::kSubscribe:
            handle_subscribe(peer, frame, false);
            break;
        case FrameType::kUnsubscribe:
            handle_subscribe(peer, frame, true);
            break;
        case FrameType::kPublish:
            handle_publish(peer, frame);
            break;
        case FrameType::kShmRegister:
            handle_shm_register(peer, frame, std::move(attached_fd));
            break;
        case FrameType::kShmPublish:
            handle_shm_publish(peer, frame);
            break;
        case FrameType::kRpcRegister:
            handle_rpc_register(peer, frame);
            break;
        case FrameType::kRpcReq:
            handle_rpc_req(peer, frame);
            break;
        case FrameType::kRpcResp:
            handle_rpc_resp(peer, frame);
            break;
        case FrameType::kHeartbeat:
            peer.conn->send_frame(FrameType::kHeartbeatAck, kFlagNone, frame.header.req_id, nullptr, 0);
            break;
        case FrameType::kAdminReq:
            handle_admin_req(peer, frame);
            break;
        default:
            send_error(peer.conn, frame.header.req_id, ErrorCode::kProtocolError, "unexpected frame type");
            break;
    }
}

void Broker::on_peer_close(uint64_t peer_id, const Status&) {
    auto it = peers_.find(peer_id);
    if (it == peers_.end()) return;
    auto peer = it->second;
    peer->closing = true;

    // Release any queued SHM notification refs held by this peer
    for (const auto& q : peer->pubsub_queue) {
        if (q.is_shm) {
            auto pit = shm_pools_.find(q.pool_id);
            if (pit != shm_pools_.end()) {
                pit->second.pool->drop_refs(q.slot_idx, q.generation, 1);
            }
        }
    }
    peer->pubsub_queue.clear();

    router_.remove_peer(peer_id);

    for (const auto& method : peer->registered_rpcs) {
        auto rit = rpc_handlers_.find(method);
        if (rit != rpc_handlers_.end() && rit->second == peer_id) {
            rpc_handlers_.erase(rit);
        }
    }

    // Fail any in-flight RPCs where this peer was the handler
    std::vector<uint64_t> failed_rpcs;
    for (const auto& kv : pending_rpcs_) {
        if (kv.second.handler_peer_id == peer_id || kv.second.caller_peer_id == peer_id) {
            failed_rpcs.push_back(kv.first);
        }
    }
    for (uint64_t brid : failed_rpcs) {
        auto pit = pending_rpcs_.find(brid);
        if (pit == pending_rpcs_.end()) continue;
        PendingRpc pr = pit->second;
        pending_rpcs_.erase(pit);
        if (pr.timer_id != 0) loop_->cancel_timer(pr.timer_id);
        if (pr.handler_peer_id == peer_id && pr.caller_peer_id != peer_id) {
            auto cit = peers_.find(pr.caller_peer_id);
            if (cit != peers_.end() && !cit->second->closing) {
                std::vector<uint8_t> resp;
                write_u16_le(resp, static_cast<uint16_t>(ErrorCode::kPeerDisconnected));
                write_str_u16(resp, "rpc handler disconnected");
                write_bytes_u32(resp, nullptr, 0);
                cit->second->conn->send_frame(FrameType::kRpcResp, kFlagNone, pr.caller_req_id, resp);
            }
        }
    }

    // Reclaim SHM slots owned by this peer's PID and drop owned pools
    if (peer->pid > 0) {
        size_t reclaimed = 0;
        for (auto& kv : shm_pools_) {
            reclaimed += kv.second.pool->reclaim_pid(peer->pid);
        }
        if (reclaimed > 0) {
            metrics_.shm_orphans_reclaimed_total.fetch_add(reclaimed, std::memory_order_relaxed);
        }
    }

    std::vector<uint64_t> owned_pools;
    for (const auto& kv : shm_pools_) {
        if (kv.second.owner_peer_id == peer_id) {
            owned_pools.push_back(kv.first);
        }
    }
    for (uint64_t pool_id : owned_pools) {
        shm_pools_.erase(pool_id);
    }

    peers_.erase(peer_id);
    cleanup_unused_pools();
    metrics_.connected_peers.store(peers_.size(), std::memory_order_relaxed);
    metrics_.active_shm_pools.store(shm_pools_.size(), std::memory_order_relaxed);
}

void Broker::on_low_watermark(uint64_t peer_id) {
    auto it = peers_.find(peer_id);
    if (it == peers_.end() || it->second->closing) return;
    flush_pubsub_queue(*it->second);
}

void Broker::handle_hello(PeerState& peer, const Frame& frame) {
    const uint8_t* p = frame.payload.data();
    size_t rem = frame.payload.size();
    std::string name;
    uint32_t pid = 0;
    if (!read_str_u16(p, rem, name) || !read_u32_le(p, rem, pid)) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kProtocolError, "bad hello payload");
        return;
    }
    if (!name.empty()) peer.name = std::move(name);
    if (peer.conn && peer.conn->is_uds()) {
        struct ucred cred {};
        socklen_t len = sizeof(cred);
        if (::getsockopt(peer.conn->fd(), SOL_SOCKET, SO_PEERCRED, &cred, &len) == 0 &&
            cred.pid > 0) {
            peer.pid = static_cast<int32_t>(cred.pid);
        } else {
            peer.pid = static_cast<int32_t>(pid);
        }
    } else {
        // TCP peers cannot claim a local PID for SHM orphan reclamation.
        peer.pid = 0;
    }

    std::vector<uint8_t> ack;
    write_u64_le(ack, peer.id);
    peer.conn->send_frame(FrameType::kHelloAck, kFlagNone, frame.header.req_id, ack);
}

void Broker::handle_subscribe(PeerState& peer, const Frame& frame, bool unsub) {
    const uint8_t* p = frame.payload.data();
    size_t rem = frame.payload.size();
    std::string pattern;
    if (!read_str_u16(p, rem, pattern) || pattern.empty()) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kInvalidArgument, "empty topic pattern");
        return;
    }
    if (unsub) {
        router_.unsubscribe(peer.id, pattern);
    } else {
        router_.subscribe(peer.id, pattern);
    }
}

void Broker::handle_publish(PeerState& peer, const Frame& frame) {
    const uint8_t* p = frame.payload.data();
    size_t rem = frame.payload.size();
    std::string topic;
    if (!read_str_u16(p, rem, topic)) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kProtocolError, "bad publish payload");
        return;
    }
    metrics_.messages_published_total.fetch_add(1, std::memory_order_relaxed);

    auto subs = router_.match_subscribers(topic);
    for (uint64_t sub_id : subs) {
        auto sit = peers_.find(sub_id);
        if (sit == peers_.end() || sit->second->closing) continue;
        QueuedPubSub msg;
        msg.type = FrameType::kPublish;
        msg.flags = kFlagNone;
        msg.payload = frame.payload;
        msg.topic = topic;
        enqueue_pubsub(*sit->second, std::move(msg));
    }
    (void)peer;
}

void Broker::handle_shm_register(PeerState& peer, const Frame& frame, UniqueFd fd) {
    if (!fd.valid()) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kInvalidArgument, "SHM_REGISTER requires fd");
        return;
    }
    const uint8_t* p = frame.payload.data();
    size_t rem = frame.payload.size();
    uint64_t pool_id = 0;
    if (!read_u64_le(p, rem, pool_id)) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kProtocolError, "bad SHM_REGISTER payload");
        return;
    }
    auto existing = shm_pools_.find(pool_id);
    if (existing != shm_pools_.end() && existing->second.owner_peer_id != peer.id) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kAlreadyExists, "pool_id already registered");
        return;
    }
    auto pool_res = ShmPool::attach(std::move(fd));
    if (!pool_res.is_ok()) {
        send_error(peer.conn, frame.header.req_id, pool_res.status().code(), pool_res.status().message());
        return;
    }
    PoolEntry entry;
    entry.pool_id = pool_id;
    entry.owner_peer_id = peer.id;
    entry.pool = std::move(pool_res.value());
    shm_pools_[pool_id] = std::move(entry);
    metrics_.active_shm_pools.store(shm_pools_.size(), std::memory_order_relaxed);
}

void Broker::handle_shm_publish(PeerState& peer, const Frame& frame) {
    const uint8_t* p = frame.payload.data();
    size_t rem = frame.payload.size();
    uint64_t pool_id = 0;
    uint32_t slot_idx = 0, gen = 0, payload_len = 0, payload_crc = 0;
    std::string topic;
    if (!read_u64_le(p, rem, pool_id) || !read_u32_le(p, rem, slot_idx) ||
        !read_u32_le(p, rem, gen) || !read_u32_le(p, rem, payload_len) ||
        !read_u32_le(p, rem, payload_crc) || !read_str_u16(p, rem, topic)) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kProtocolError, "bad SHM_PUBLISH payload");
        return;
    }

    auto pit = shm_pools_.find(pool_id);
    if (pit == shm_pools_.end()) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kNotFound, "unknown shm pool_id");
        return;
    }
    PoolEntry entry = pit->second;
    if (entry.owner_peer_id != peer.id) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kInvalidArgument,
                   "shm pool owned by another peer");
        return;
    }

    metrics_.messages_published_total.fetch_add(1, std::memory_order_relaxed);
    metrics_.shm_frames_published_total.fetch_add(1, std::memory_order_relaxed);

    auto subs = router_.match_subscribers(topic);
    std::vector<std::shared_ptr<PeerState>> uds_subs;
    std::vector<std::shared_ptr<PeerState>> tcp_subs;
    for (uint64_t sub_id : subs) {
        auto sit = peers_.find(sub_id);
        if (sit == peers_.end() || sit->second->closing) continue;
        if (sit->second->conn->is_uds()) {
            uds_subs.push_back(sit->second);
        } else {
            tcp_subs.push_back(sit->second);
        }
    }

    // Fallback copy for any TCP subscribers
    if (!tcp_subs.empty()) {
        auto rl = entry.pool->acquire_read(slot_idx, gen);
        if (rl.is_ok()) {
            std::vector<uint8_t> copy_payload;
            write_str_u16(copy_payload, topic);
            write_bytes_u32(copy_payload, rl.value().data, rl.value().len);
            // Note: acquire_read doesn't increment ref_count; don't drop_refs via release_read here,
            // instead just mark inactive or let UDS ref logic handle ref_count.
            rl.value().active = false;
            for (auto& sub : tcp_subs) {
                QueuedPubSub msg;
                msg.type = FrameType::kPublish;
                msg.flags = kFlagNone;
                msg.payload = copy_payload;
                msg.topic = topic;
                enqueue_pubsub(*sub, std::move(msg));
            }
        }
    }

    if (uds_subs.empty()) {
        // Producer committed with consumer_refs = 1; release it so slot becomes FREE.
        entry.pool->drop_refs(slot_idx, gen, 1);
        return;
    }

    if (uds_subs.size() > 1) {
        if (!entry.pool->add_refs(slot_idx, gen, static_cast<uint32_t>(uds_subs.size() - 1))) {
            entry.pool->drop_refs(slot_idx, gen, 1);
            return;
        }
    }

    for (auto& sub : uds_subs) {
        ensure_shm_attached(*sub, entry);
        QueuedPubSub msg;
        msg.type = FrameType::kShmNotify;
        msg.flags = kFlagZeroCopy;
        msg.payload = frame.payload;
        msg.topic = topic;
        msg.is_shm = true;
        msg.pool_id = pool_id;
        msg.slot_idx = slot_idx;
        msg.generation = gen;
        enqueue_pubsub(*sub, std::move(msg));
    }
    (void)peer;
}

void Broker::ensure_shm_attached(PeerState& sub, const PoolEntry& entry) {
    if (sub.attached_pools.count(entry.pool_id) != 0) {
        return;
    }
    std::vector<uint8_t> payload;
    write_u64_le(payload, entry.pool_id);
    write_u32_le(payload, entry.pool->slot_count());
    write_u32_le(payload, entry.pool->slot_size());
    if (sub.conn->send_frame(FrameType::kShmAttach, kFlagHasFd, 0, payload, entry.pool->fd()).is_ok()) {
        sub.attached_pools.insert(entry.pool_id);
    }
}

void Broker::enqueue_pubsub(PeerState& sub, QueuedPubSub msg) {
    if (sub.closing) {
        if (msg.is_shm) {
            auto pit = shm_pools_.find(msg.pool_id);
            if (pit != shm_pools_.end()) pit->second.pool->drop_refs(msg.slot_idx, msg.generation, 1);
        }
        return;
    }

    const bool congested =
        sub.conn->above_high_watermark() || !sub.pubsub_queue.empty();

    if (!congested) {
        Status st = sub.conn->send_frame(msg.type, msg.flags, 0, msg.payload);
        if (st.is_ok()) {
            return;
        }
    }

    // Backpressure triggered
    if (opts_.slow_policy == SlowConsumerPolicy::kDisconnect) {
        if (msg.is_shm) {
            auto pit = shm_pools_.find(msg.pool_id);
            if (pit != shm_pools_.end()) pit->second.pool->drop_refs(msg.slot_idx, msg.generation, 1);
        }
        metrics_.messages_dropped_total.fetch_add(1, std::memory_order_relaxed);
        metrics_.peer_evictions_total.fetch_add(1, std::memory_order_relaxed);
        router_.record_drop(msg.topic, 1);
        sub.conn->close(Status::error(ErrorCode::kBufferFull, "slow consumer disconnected"));
        return;
    }

    // SlowConsumerPolicy::kDropOldest
    if (opts_.max_pending_pubsub > 0 && sub.pubsub_queue.size() >= opts_.max_pending_pubsub) {
        QueuedPubSub oldest = std::move(sub.pubsub_queue.front());
        sub.pubsub_queue.pop_front();
        if (oldest.is_shm) {
            auto pit = shm_pools_.find(oldest.pool_id);
            if (pit != shm_pools_.end()) {
                pit->second.pool->drop_refs(oldest.slot_idx, oldest.generation, 1);
            }
        }
        metrics_.messages_dropped_total.fetch_add(1, std::memory_order_relaxed);
        router_.record_drop(oldest.topic, 1);
    }
    const bool was_empty = sub.pubsub_queue.empty();
    sub.pubsub_queue.push_back(std::move(msg));
    if (was_empty && !sub.conn->above_high_watermark()) {
        const uint64_t sub_id = sub.id;
        auto alive = alive_;
        loop_->queue_in_loop([this, alive, sub_id]() {
            if (!alive->load(std::memory_order_acquire)) return;
            auto it = peers_.find(sub_id);
            if (it != peers_.end() && !it->second->closing) {
                flush_pubsub_queue(*it->second);
            }
        });
    }
}

void Broker::flush_pubsub_queue(PeerState& sub) {
    while (!sub.closing && !sub.pubsub_queue.empty() && !sub.conn->above_high_watermark()) {
        const QueuedPubSub& next = sub.pubsub_queue.front();
        Status st = sub.conn->send_frame(next.type, next.flags, 0, next.payload);
        if (!st.is_ok()) {
            break;
        }
        sub.pubsub_queue.pop_front();
    }
}

void Broker::handle_rpc_register(PeerState& peer, const Frame& frame) {
    const uint8_t* p = frame.payload.data();
    size_t rem = frame.payload.size();
    std::string method;
    if (!read_str_u16(p, rem, method) || method.empty()) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kInvalidArgument, "empty rpc method");
        return;
    }
    auto existing = rpc_handlers_.find(method);
    if (existing != rpc_handlers_.end() && existing->second != peer.id) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kAlreadyExists, "rpc method already registered");
        return;
    }
    rpc_handlers_[method] = peer.id;
    peer.registered_rpcs.insert(method);
}

void Broker::handle_rpc_req(PeerState& peer, const Frame& frame) {
    const uint8_t* p = frame.payload.data();
    size_t rem = frame.payload.size();
    std::string method;
    uint32_t timeout_ms = 0;
    std::vector<uint8_t> body;
    if (!read_str_u16(p, rem, method) || !read_u32_le(p, rem, timeout_ms) ||
        !read_bytes_u32(p, rem, body)) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kProtocolError, "bad rpc req");
        return;
    }
    metrics_.rpc_requests_total.fetch_add(1, std::memory_order_relaxed);

    auto rit = rpc_handlers_.find(method);
    if (rit == rpc_handlers_.end()) {
        std::vector<uint8_t> resp;
        write_u16_le(resp, static_cast<uint16_t>(ErrorCode::kNotFound));
        write_str_u16(resp, "rpc method not registered");
        write_bytes_u32(resp, nullptr, 0);
        peer.conn->send_frame(FrameType::kRpcResp, kFlagNone, frame.header.req_id, resp);
        return;
    }

    auto hit = peers_.find(rit->second);
    if (hit == peers_.end() || hit->second->closing) {
        std::vector<uint8_t> resp;
        write_u16_le(resp, static_cast<uint16_t>(ErrorCode::kPeerDisconnected));
        write_str_u16(resp, "rpc handler unavailable");
        write_bytes_u32(resp, nullptr, 0);
        peer.conn->send_frame(FrameType::kRpcResp, kFlagNone, frame.header.req_id, resp);
        return;
    }

    const uint64_t brid = next_broker_req_id_++;
    PendingRpc pr;
    pr.broker_req_id = brid;
    pr.caller_peer_id = peer.id;
    pr.caller_req_id = frame.header.req_id;
    pr.handler_peer_id = hit->second->id;

    const int64_t eff_timeout = timeout_ms > 0 ? static_cast<int64_t>(timeout_ms) : 2000;
    pr.timer_id = loop_->run_after(eff_timeout, [this, brid]() {
        auto it = pending_rpcs_.find(brid);
        if (it == pending_rpcs_.end()) return;
        PendingRpc timed_out = it->second;
        pending_rpcs_.erase(it);
        metrics_.rpc_timeouts_total.fetch_add(1, std::memory_order_relaxed);

        auto cit = peers_.find(timed_out.caller_peer_id);
        if (cit != peers_.end() && !cit->second->closing) {
            std::vector<uint8_t> resp;
            write_u16_le(resp, static_cast<uint16_t>(ErrorCode::kTimeout));
            write_str_u16(resp, "rpc timeout");
            write_bytes_u32(resp, nullptr, 0);
            cit->second->conn->send_frame(FrameType::kRpcResp, kFlagNone, timed_out.caller_req_id, resp);
        }
    });

    pending_rpcs_[brid] = pr;
    hit->second->conn->send_frame(FrameType::kRpcReq, kFlagNone, brid, frame.payload);
}

void Broker::handle_rpc_resp(PeerState& peer, const Frame& frame) {
    auto it = pending_rpcs_.find(frame.header.req_id);
    if (it == pending_rpcs_.end()) {
        return;  // Already timed out or caller gone
    }
    if (it->second.handler_peer_id != peer.id) {
        return;  // Unauthorized responder
    }
    PendingRpc pr = it->second;
    pending_rpcs_.erase(it);
    if (pr.timer_id != 0) {
        loop_->cancel_timer(pr.timer_id);
    }
    auto cit = peers_.find(pr.caller_peer_id);
    if (cit != peers_.end() && !cit->second->closing) {
        cit->second->conn->send_frame(FrameType::kRpcResp, kFlagNone, pr.caller_req_id, frame.payload);
    }
}

void Broker::handle_admin_req(PeerState& peer, const Frame& frame) {
    const uint8_t* p = frame.payload.data();
    size_t rem = frame.payload.size();
    std::string cmd;
    if (!read_str_u16(p, rem, cmd)) {
        send_error(peer.conn, frame.header.req_id, ErrorCode::kProtocolError, "bad admin req");
        return;
    }

    std::string body;
    ErrorCode code = ErrorCode::kOk;
    if (cmd == "ping") {
        body = "pong";
    } else if (cmd == "stats") {
        body = metrics_.render_json();
    } else if (cmd == "metrics") {
        body = metrics_.render_prometheus();
    } else if (cmd == "topics") {
        auto snap = router_.snapshot();
        std::ostringstream oss;
        oss << "[";
        bool first = true;
        for (const auto& kv : snap) {
            if (!first) oss << ",";
            first = false;
            oss << "{\"topic\":\"" << kv.first << "\","
                << "\"subscribers\":" << kv.second.subscriber_count << ","
                << "\"published\":" << kv.second.messages_published << ","
                << "\"dropped\":" << kv.second.messages_dropped << "}";
        }
        oss << "]";
        body = oss.str();
    } else if (cmd == "peers") {
        std::ostringstream oss;
        oss << "[";
        bool first = true;
        for (const auto& kv : peers_) {
            if (!first) oss << ",";
            first = false;
            oss << "{\"id\":" << kv.second->id << ","
                << "\"name\":\"" << kv.second->name << "\","
                << "\"pid\":" << kv.second->pid << ","
                << "\"transport\":\"" << (kv.second->conn->is_uds() ? "uds" : "tcp") << "\","
                << "\"outbound_bytes\":" << kv.second->conn->outbound_bytes() << "}";
        }
        oss << "]";
        body = oss.str();
    } else {
        code = ErrorCode::kInvalidArgument;
        body = "unknown admin command: " + cmd;
    }

    std::vector<uint8_t> resp;
    write_u16_le(resp, static_cast<uint16_t>(code));
    write_bytes_u32(resp, body.data(), static_cast<uint32_t>(body.size()));
    peer.conn->send_frame(FrameType::kAdminResp, kFlagNone, frame.header.req_id, resp);
}

void Broker::send_error(const std::shared_ptr<Connection>& conn,
                        uint64_t req_id,
                        ErrorCode code,
                        const std::string& msg) {
    std::vector<uint8_t> payload;
    write_u16_le(payload, static_cast<uint16_t>(code));
    write_str_u16(payload, msg);
    conn->send_frame(FrameType::kError, kFlagNone, req_id, payload);
}

void Broker::on_heartbeat_scan() {
    if (opts_.heartbeat_timeout_ms <= 0) return;
    const int64_t now = steady_ns();
    const int64_t limit_ns = opts_.heartbeat_timeout_ms * 1000000LL;

    std::vector<std::shared_ptr<PeerState>> stale;
    for (const auto& kv : peers_) {
        if (now - kv.second->last_seen_ns > limit_ns) {
            stale.push_back(kv.second);
        }
    }
    for (auto& p : stale) {
        if (!p->closing && p->conn) {
            metrics_.peer_evictions_total.fetch_add(1, std::memory_order_relaxed);
            p->conn->close(Status::error(ErrorCode::kTimeout, "heartbeat timeout"));
        }
    }
}

void Broker::on_orphan_scan() {
    size_t reclaimed = 0;
    const int64_t now = steady_ns();
    for (auto& kv : shm_pools_) {
        reclaimed += kv.second.pool->reclaim_orphans(now);
    }
    if (reclaimed > 0) {
        metrics_.shm_orphans_reclaimed_total.fetch_add(reclaimed, std::memory_order_relaxed);
    }
}

void Broker::cleanup_unused_pools() {
    // Pools are already dropped when their owner peer disconnects;
    // also remove any stale references from attached_pools if needed.
    metrics_.active_shm_pools.store(shm_pools_.size(), std::memory_order_relaxed);
}

}  // namespace edge_ipc
