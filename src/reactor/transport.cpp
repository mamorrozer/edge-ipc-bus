#include "edge_ipc/reactor/transport.hpp"
#include "edge_ipc/common/logger.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

namespace edge_ipc {
namespace {

bool set_nonblocking_cloexec(int fd) noexcept {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0) {
        return false;
    }
    int fd_flags = ::fcntl(fd, F_GETFD, 0);
    if (fd_flags < 0 || ::fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC) != 0) {
        return false;
    }
    return true;
}

bool fill_sockaddr_un(const std::string& path, struct sockaddr_un& addr, socklen_t& len) noexcept {
    std::memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    if (path.empty()) return false;
    if (path[0] == '@') {
        // Linux abstract namespace
        if (path.size() >= sizeof(addr.sun_path)) return false;
        addr.sun_path[0] = '\0';
        std::memcpy(addr.sun_path + 1, path.data() + 1, path.size() - 1);
        len = static_cast<socklen_t>(offsetof(struct sockaddr_un, sun_path) + path.size());
        return true;
    }
    if (path.size() >= sizeof(addr.sun_path)) return false;
    std::memcpy(addr.sun_path, path.data(), path.size() + 1);
    len = static_cast<socklen_t>(offsetof(struct sockaddr_un, sun_path) + path.size() + 1);
    return true;
}

}  // namespace

Connection::Connection(EventLoop* loop, UniqueFd fd, bool is_uds, ConnectionOptions opts)
    : loop_(loop),
      fd_(std::move(fd)),
      is_uds_(is_uds),
      opts_(opts),
      read_buf_(8192, opts.read_buffer_max),
      decoder_(opts.max_payload_size) {
    if (fd_.valid()) {
        set_nonblocking_cloexec(fd_.get());
    }
}

Connection::~Connection() {
    if (!closed_ && loop_ && fd_.valid()) {
        loop_->remove_fd(fd_.get());
    }
}

void Connection::start() {
    if (closed_ || !loop_ || !fd_.valid()) return;
    auto self = shared_from_this();
    loop_->add_fd(fd_.get(), EPOLLIN | EPOLLRDHUP,
                  [self](uint32_t events) { self->handle_events(events); });
}

void Connection::close(const Status& reason) {
    if (closed_) return;
    closed_ = true;
    if (loop_ && fd_.valid()) {
        loop_->remove_fd(fd_.get());
    }
    fd_.reset();
    outbound_.clear();
    total_queued_bytes_ = 0;
    pending_fds_.clear();

    if (on_close_) {
        auto cb = std::move(on_close_);
        on_close_ = nullptr;
        cb(shared_from_this(), reason);
    }
}

Status Connection::send_frame(FrameType type,
                              uint16_t flags,
                              uint64_t req_id,
                              const void* payload,
                              uint32_t payload_len,
                              int fd_to_send) {
    if (closed_) {
        return Status::error(ErrorCode::kPeerDisconnected, "connection closed");
    }
    if (fd_to_send >= 0) {
        if (!is_uds_) {
            return Status::error(ErrorCode::kInvalidArgument, "cannot send fd over non-UDS socket");
        }
        flags = static_cast<uint16_t>(flags | kFlagHasFd);
    }

    std::vector<uint8_t> encoded = FrameCodec::encode(type, flags, req_id, payload, payload_len);
    if (total_queued_bytes_ + encoded.size() > opts_.max_outbound_bytes) {
        return Status::error(ErrorCode::kBufferFull, "outbound buffer limit exceeded");
    }

    UniqueFd dup_fd;
    if (fd_to_send >= 0) {
        int dfd = ::fcntl(fd_to_send, F_DUPFD_CLOEXEC, 0);
        if (dfd < 0) {
            return Status::error(ErrorCode::kSysError, std::strerror(errno));
        }
        dup_fd.reset(dfd);
    }

    // Coalesce plain data into last plain chunk when no fd is attached,
    // but keep fd-bearing frames in their own chunk so sendmsg sends the fd
    // with the first byte of that frame.
    if (!dup_fd.valid() && !outbound_.empty() && !outbound_.back().fd.valid() &&
        outbound_.back().offset == 0 && outbound_.back().data.size() < 65536) {
        const size_t added = encoded.size();
        outbound_.back().data.insert(outbound_.back().data.end(), encoded.begin(), encoded.end());
        total_queued_bytes_ += added;
    } else {
        OutboundChunk chunk;
        total_queued_bytes_ += encoded.size();
        chunk.data = std::move(encoded);
        chunk.fd = std::move(dup_fd);
        outbound_.push_back(std::move(chunk));
    }

    check_watermarks_after_enqueue();
    handle_write();
    if (!closed_ && !outbound_.empty()) {
        update_epoll_out(true);
    }
    return Status::ok();
}

Status Connection::send_raw(const void* data, size_t len) {
    if (closed_) {
        return Status::error(ErrorCode::kPeerDisconnected, "connection closed");
    }
    if (len == 0) return Status::ok();
    if (total_queued_bytes_ + len > opts_.max_outbound_bytes) {
        return Status::error(ErrorCode::kBufferFull, "outbound buffer limit exceeded");
    }
    const auto* bytes = static_cast<const uint8_t*>(data);
    OutboundChunk chunk;
    chunk.data.assign(bytes, bytes + len);
    total_queued_bytes_ += len;
    outbound_.push_back(std::move(chunk));

    check_watermarks_after_enqueue();
    handle_write();
    if (!closed_ && !outbound_.empty()) {
        update_epoll_out(true);
    }
    return Status::ok();
}

void Connection::handle_events(uint32_t events) {
    if (closed_) return;

    if (events & (EPOLLERR | EPOLLHUP)) {
        // Drain any remaining readable bytes before closing
        if (events & EPOLLIN) {
            handle_read();
        }
        if (!closed_) {
            close(Status::error(ErrorCode::kPeerDisconnected, "peer hangup or error"));
        }
        return;
    }

    if (events & EPOLLIN) {
        handle_read();
    }
    if (!closed_ && (events & EPOLLOUT)) {
        handle_write();
    }
    if (!closed_ && (events & EPOLLRDHUP)) {
        close(Status::error(ErrorCode::kEof, "peer closed write half"));
    }
}

void Connection::handle_read() {
    auto self = shared_from_this();
    while (!closed_) {
        if (!read_buf_.ensure_writable(8192)) {
            close(Status::error(ErrorCode::kBufferFull, "read buffer overflow"));
            return;
        }

        struct iovec iov {};
        iov.iov_base = read_buf_.write_ptr();
        iov.iov_len = read_buf_.writable_bytes();

        alignas(struct cmsghdr) char cmsg_buf[CMSG_SPACE(sizeof(int) * 8)]{};
        struct msghdr msg {};
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;
        if (is_uds_) {
            msg.msg_control = cmsg_buf;
            msg.msg_controllen = sizeof(cmsg_buf);
        }

        ssize_t n = ::recvmsg(fd_.get(), &msg, is_uds_ ? MSG_CMSG_CLOEXEC : 0);
        if (n > 0) {
            read_buf_.commit_write(static_cast<size_t>(n));
            if (is_uds_ && msg.msg_controllen > 0) {
                for (struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr;
                     cmsg = CMSG_NXTHDR(&msg, cmsg)) {
                    if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS) {
                        const size_t fd_count =
                            (cmsg->cmsg_len - CMSG_LEN(0)) / sizeof(int);
                        const auto* fds = reinterpret_cast<const int*>(CMSG_DATA(cmsg));
                        for (size_t i = 0; i < fd_count; ++i) {
                            pending_fds_.emplace_back(fds[i]);
                        }
                    }
                }
            }

            while (!closed_) {
                Frame frame;
                Status err;
                DecodeResult dr = decoder_.decode(read_buf_, frame, err);
                if (dr == DecodeResult::kNeedMore) {
                    break;
                }
                if (dr == DecodeResult::kError) {
                    close(err);
                    return;
                }
                UniqueFd attached_fd;
                if ((frame.header.flags & kFlagHasFd) != 0) {
                    if (pending_fds_.empty()) {
                        close(Status::error(ErrorCode::kProtocolError,
                                            "frame flagged HAS_FD without SCM_RIGHTS fd"));
                        return;
                    }
                    attached_fd = std::move(pending_fds_.front());
                    pending_fds_.pop_front();
                }
                if (on_frame_) {
                    on_frame_(self, std::move(frame), std::move(attached_fd));
                }
            }
        } else if (n == 0) {
            close(Status::error(ErrorCode::kEof, "eof"));
            return;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            close(Status::error(ErrorCode::kSysError, std::strerror(errno)));
            return;
        }
    }
}

void Connection::handle_write() {
    while (!closed_ && !outbound_.empty()) {
        auto& chunk = outbound_.front();
        struct iovec iov {};
        iov.iov_base = chunk.data.data() + chunk.offset;
        iov.iov_len = chunk.data.size() - chunk.offset;

        alignas(struct cmsghdr) char cmsg_buf[CMSG_SPACE(sizeof(int))]{};
        struct msghdr msg {};
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;

        if (is_uds_ && chunk.fd.valid() && chunk.offset == 0) {
            msg.msg_control = cmsg_buf;
            msg.msg_controllen = sizeof(cmsg_buf);
            struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg);
            cmsg->cmsg_level = SOL_SOCKET;
            cmsg->cmsg_type = SCM_RIGHTS;
            cmsg->cmsg_len = CMSG_LEN(sizeof(int));
            int raw_fd = chunk.fd.get();
            std::memcpy(CMSG_DATA(cmsg), &raw_fd, sizeof(int));
        }

        ssize_t n = ::sendmsg(fd_.get(), &msg, MSG_NOSIGNAL);
        if (n > 0) {
            // Once any byte of an fd-bearing chunk is accepted by the kernel,
            // SCM_RIGHTS ancillary data has been transferred; release our fd.
            if (chunk.fd.valid() && chunk.offset == 0) {
                chunk.fd.reset();
            }
            chunk.offset += static_cast<size_t>(n);
            total_queued_bytes_ -= static_cast<size_t>(n);
            if (chunk.offset >= chunk.data.size()) {
                outbound_.pop_front();
            }
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            break;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            close(Status::error(ErrorCode::kSysError, std::strerror(errno)));
            return;
        }
    }

    if (!closed_) {
        check_watermarks_after_drain();
        if (outbound_.empty() && epoll_out_enabled_) {
            update_epoll_out(false);
        }
    }
}

void Connection::update_epoll_out(bool enable) {
    if (closed_ || !loop_ || !fd_.valid() || epoll_out_enabled_ == enable) {
        return;
    }
    epoll_out_enabled_ = enable;
    uint32_t events = EPOLLIN | EPOLLRDHUP | (enable ? EPOLLOUT : 0U);
    loop_->update_fd(fd_.get(), events);
}

void Connection::check_watermarks_after_enqueue() {
    if (!high_watermarked_ && opts_.write_high_watermark > 0 &&
        total_queued_bytes_ >= opts_.write_high_watermark) {
        high_watermarked_ = true;
        if (on_high_watermark_) {
            on_high_watermark_(shared_from_this(), total_queued_bytes_);
        }
    }
}

void Connection::check_watermarks_after_drain() {
    if (high_watermarked_ && total_queued_bytes_ <= opts_.write_low_watermark) {
        high_watermarked_ = false;
        if (on_low_watermark_) {
            on_low_watermark_(shared_from_this(), total_queued_bytes_);
        }
    }
}

// ---- Listener ----

Listener::Listener(EventLoop* loop, AcceptCallback cb)
    : loop_(loop), on_accept_(std::move(cb)) {}

Listener::~Listener() {
    stop();
}

Status Listener::listen_uds(const std::string& path, int backlog) {
    stop();
    int sfd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (sfd < 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    UniqueFd fd(sfd);

    struct sockaddr_un addr {};
    socklen_t len = 0;
    if (!fill_sockaddr_un(path, addr, len)) {
        return Status::error(ErrorCode::kInvalidArgument, "invalid UDS path");
    }

    if (path[0] != '@') {
        ::unlink(path.c_str());
        unlink_on_stop_ = true;
    } else {
        unlink_on_stop_ = false;
    }

    if (::bind(fd.get(), reinterpret_cast<struct sockaddr*>(&addr), len) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    if (::listen(fd.get(), backlog) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }

    fd_ = std::move(fd);
    is_uds_ = true;
    uds_path_ = path;

    return loop_->add_fd(fd_.get(), EPOLLIN, [this](uint32_t) { handle_accept(); });
}

Status Listener::listen_tcp(const std::string& host, uint16_t port, int backlog) {
    stop();
    int sfd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (sfd < 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    UniqueFd fd(sfd);

    int yes = 1;
    ::setsockopt(fd.get(), SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    struct sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (host.empty() || host == "0.0.0.0") {
        addr.sin_addr.s_addr = INADDR_ANY;
    } else if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        return Status::error(ErrorCode::kInvalidArgument, "invalid IPv4 host");
    }

    if (::bind(fd.get(), reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    if (::listen(fd.get(), backlog) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }

    struct sockaddr_in bound {};
    socklen_t blen = sizeof(bound);
    if (::getsockname(fd.get(), reinterpret_cast<struct sockaddr*>(&bound), &blen) == 0) {
        bound_port_ = ntohs(bound.sin_port);
    }

    fd_ = std::move(fd);
    is_uds_ = false;

    return loop_->add_fd(fd_.get(), EPOLLIN, [this](uint32_t) { handle_accept(); });
}

void Listener::stop() {
    if (fd_.valid()) {
        if (loop_) {
            loop_->remove_fd(fd_.get());
        }
        fd_.reset();
    }
    if (unlink_on_stop_ && !uds_path_.empty()) {
        ::unlink(uds_path_.c_str());
        unlink_on_stop_ = false;
    }
    uds_path_.clear();
    bound_port_ = 0;
}

void Listener::handle_accept() {
    while (fd_.valid()) {
        int cfd = ::accept4(fd_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (cfd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            EDGE_LOG_WARN("accept4 error: %s", std::strerror(errno));
            break;
        }
        if (!is_uds_) {
            int yes = 1;
            ::setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
        }
        if (on_accept_) {
            on_accept_(UniqueFd(cfd), is_uds_);
        }
    }
}

Result<UniqueFd> connect_uds_socket(const std::string& path, bool nonblocking) {
    int type = SOCK_STREAM | SOCK_CLOEXEC | (nonblocking ? SOCK_NONBLOCK : 0);
    int sfd = ::socket(AF_UNIX, type, 0);
    if (sfd < 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    UniqueFd fd(sfd);

    struct sockaddr_un addr {};
    socklen_t len = 0;
    if (!fill_sockaddr_un(path, addr, len)) {
        return Status::error(ErrorCode::kInvalidArgument, "invalid UDS path");
    }

    if (::connect(fd.get(), reinterpret_cast<struct sockaddr*>(&addr), len) != 0) {
        if (!(nonblocking && errno == EINPROGRESS)) {
            return Status::error(ErrorCode::kSysError, std::strerror(errno));
        }
    }
    if (nonblocking) {
        set_nonblocking_cloexec(fd.get());
    }
    return fd;
}

Result<UniqueFd> connect_tcp_socket(const std::string& host, uint16_t port, bool nonblocking) {
    int type = SOCK_STREAM | SOCK_CLOEXEC | (nonblocking ? SOCK_NONBLOCK : 0);
    int sfd = ::socket(AF_INET, type, 0);
    if (sfd < 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    UniqueFd fd(sfd);

    int yes = 1;
    ::setsockopt(fd.get(), IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));

    struct sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        return Status::error(ErrorCode::kInvalidArgument, "invalid IPv4 host");
    }

    if (::connect(fd.get(), reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
        if (!(nonblocking && errno == EINPROGRESS)) {
            return Status::error(ErrorCode::kSysError, std::strerror(errno));
        }
    }
    return fd;
}

}  // namespace edge_ipc
