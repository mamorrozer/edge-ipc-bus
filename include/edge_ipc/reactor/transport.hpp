#pragma once

#include "edge_ipc/common/noncopyable.hpp"
#include "edge_ipc/common/status.hpp"
#include "edge_ipc/reactor/byte_buffer.hpp"
#include "edge_ipc/reactor/event_loop.hpp"
#include "edge_ipc/reactor/protocol.hpp"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace edge_ipc {

struct ConnectionOptions {
    size_t read_buffer_max{32U * 1024U * 1024U};
    size_t write_high_watermark{4U * 1024U * 1024U};
    size_t write_low_watermark{1U * 1024U * 1024U};
    size_t max_outbound_bytes{32U * 1024U * 1024U};
    uint32_t max_payload_size{kDefaultMaxPayloadSize};
};

/// Non-blocking edge-triggered framed connection supporting UDS SCM_RIGHTS fd passing
/// and high/low watermark write-buffer backpressure.
class Connection : public NonCopyable, public std::enable_shared_from_this<Connection> {
public:
    using FrameCallback = std::function<void(const std::shared_ptr<Connection>&, Frame&&, UniqueFd)>;
    using CloseCallback = std::function<void(const std::shared_ptr<Connection>&, const Status&)>;
    using WatermarkCallback = std::function<void(const std::shared_ptr<Connection>&, size_t queued_bytes)>;

    Connection(EventLoop* loop,
               UniqueFd fd,
               bool is_uds,
               ConnectionOptions opts = {});
    ~Connection();

    void start();
    void close(const Status& reason = Status::ok());

    /// Enqueues a framed message (optionally accompanied by an fd over UDS).
    Status send_frame(FrameType type,
                      uint16_t flags,
                      uint64_t req_id,
                      const void* payload,
                      uint32_t payload_len,
                      int fd_to_send = -1);

    Status send_frame(FrameType type,
                      uint16_t flags,
                      uint64_t req_id,
                      const std::vector<uint8_t>& payload,
                      int fd_to_send = -1) {
        return send_frame(type, flags, req_id,
                          payload.empty() ? nullptr : payload.data(),
                          static_cast<uint32_t>(payload.size()),
                          fd_to_send);
    }

    /// Sends raw pre-formatted bytes (e.g., HTTP response on metrics port).
    Status send_raw(const void* data, size_t len);

    int fd() const noexcept { return fd_.get(); }
    bool is_uds() const noexcept { return is_uds_; }
    bool is_closed() const noexcept { return closed_; }
    size_t outbound_bytes() const noexcept { return total_queued_bytes_; }
    bool above_high_watermark() const noexcept { return high_watermarked_; }

    void set_frame_callback(FrameCallback cb) { on_frame_ = std::move(cb); }
    void set_close_callback(CloseCallback cb) { on_close_ = std::move(cb); }
    void set_high_watermark_callback(WatermarkCallback cb) { on_high_watermark_ = std::move(cb); }
    void set_low_watermark_callback(WatermarkCallback cb) { on_low_watermark_ = std::move(cb); }

private:
    struct OutboundChunk {
        std::vector<uint8_t> data;
        size_t offset{0};
        UniqueFd fd;  // Valid only if attached to first byte of this chunk
    };

    void handle_events(uint32_t events);
    void handle_read();
    void handle_write();
    void update_epoll_out(bool enable);
    void check_watermarks_after_enqueue();
    void check_watermarks_after_drain();

    EventLoop* loop_;
    UniqueFd fd_;
    bool is_uds_;
    ConnectionOptions opts_;

    ByteBuffer read_buf_;
    std::deque<UniqueFd> pending_fds_;
    FrameDecoder decoder_;

    std::deque<OutboundChunk> outbound_;
    size_t total_queued_bytes_{0};
    bool epoll_out_enabled_{false};
    bool high_watermarked_{false};
    bool closed_{false};

    FrameCallback on_frame_;
    CloseCallback on_close_;
    WatermarkCallback on_high_watermark_;
    WatermarkCallback on_low_watermark_;
};

/// Non-blocking AF_UNIX or AF_INET listener.
class Listener : public NonCopyable {
public:
    using AcceptCallback = std::function<void(UniqueFd client_fd, bool is_uds)>;

    Listener(EventLoop* loop, AcceptCallback cb);
    ~Listener();

    /// Binds to UDS path (or "@name" for Linux abstract namespace).
    Status listen_uds(const std::string& path, int backlog = 128);

    /// Binds to IPv4 TCP host:port (e.g. "127.0.0.1", 0 for ephemeral).
    Status listen_tcp(const std::string& host, uint16_t port, int backlog = 128);

    uint16_t bound_port() const noexcept { return bound_port_; }
    const std::string& uds_path() const noexcept { return uds_path_; }
    void stop();

private:
    void handle_accept();

    EventLoop* loop_;
    AcceptCallback on_accept_;
    UniqueFd fd_;
    bool is_uds_{false};
    std::string uds_path_;
    bool unlink_on_stop_{false};
    uint16_t bound_port_{0};
};

/// Blocking/non-blocking helper to connect a UDS or TCP client socket.
Result<UniqueFd> connect_uds_socket(const std::string& path, bool nonblocking = true);
Result<UniqueFd> connect_tcp_socket(const std::string& host, uint16_t port, bool nonblocking = true);

}  // namespace edge_ipc
