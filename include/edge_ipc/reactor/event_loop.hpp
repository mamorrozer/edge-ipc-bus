#pragma once

#include "edge_ipc/common/noncopyable.hpp"
#include "edge_ipc/common/status.hpp"
#include "edge_ipc/reactor/timer_wheel.hpp"

#include <atomic>
#include <csignal>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

namespace edge_ipc {

/// Edge-triggered Linux epoll reactor with eventfd wakeup, timerfd wheel, and signalfd.
class EventLoop : public NonCopyable {
public:
    using FdCallback = std::function<void(uint32_t events)>;
    using Task = std::function<void()>;
    using SignalCallback = std::function<void(int signo)>;

    EventLoop();
    ~EventLoop();

    /// Registers a file descriptor with EPOLLET always enabled.
    Status add_fd(int fd, uint32_t events, FdCallback cb);
    Status update_fd(int fd, uint32_t events);
    void remove_fd(int fd);

    /// Thread-safe task posting. Executes immediately if on loop thread.
    void run_in_loop(Task task);
    void queue_in_loop(Task task);
    void wakeup();

    /// Timer helpers driven by a single timerfd.
    TimerId run_after(int64_t delay_ms, TimerCallback cb);
    TimerId run_every(int64_t interval_ms, TimerCallback cb);
    bool cancel_timer(TimerId id);

    /// Enables signalfd for SIGTERM and SIGINT graceful shutdown.
    Status enable_signal_shutdown(SignalCallback cb = {});
    void disable_signal_shutdown();

    /// Runs a single epoll_wait iteration (useful for tests/embedded polling).
    void poll_once(int timeout_ms = 0);

    /// Runs the event loop until stop() is called.
    void run();
    void stop();

    bool is_stopped() const noexcept {
        return stopped_.load(std::memory_order_acquire);
    }

    bool is_in_loop_thread() const noexcept {
        return std::this_thread::get_id() == loop_thread_id_.load(std::memory_order_acquire);
    }

    void reset_stop() noexcept {
        stopped_.store(false, std::memory_order_release);
    }

private:
    struct Channel {
        int fd{-1};
        uint32_t events{0};
        FdCallback cb;
        bool alive{true};
    };

    void handle_wakeup();
    void handle_timer();
    void handle_signal();
    void arm_timerfd();
    void drain_pending_tasks();
    void cleanup_dead_channels();

    UniqueFd epoll_fd_;
    UniqueFd wakeup_fd_;
    UniqueFd timer_fd_;
    UniqueFd signal_fd_;

    bool signal_enabled_{false};
    sigset_t saved_sigmask_{};
    SignalCallback signal_cb_;

    std::atomic<bool> stopped_{false};
    std::atomic<std::thread::id> loop_thread_id_;

    TimerWheel timer_wheel_;

    std::unordered_map<int, std::shared_ptr<Channel>> channels_;
    std::vector<std::shared_ptr<Channel>> dead_channels_;
    bool dispatching_{false};

    std::mutex tasks_mtx_;
    std::vector<Task> pending_tasks_;
};

}  // namespace edge_ipc
