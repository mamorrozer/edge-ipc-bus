#include "edge_ipc/reactor/event_loop.hpp"
#include "edge_ipc/common/logger.hpp"
#include "edge_ipc/common/time.hpp"

#include <cerrno>
#include <cstring>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/signalfd.h>
#include <sys/timerfd.h>
#include <unistd.h>

namespace edge_ipc {

EventLoop::EventLoop()
    : epoll_fd_(::epoll_create1(EPOLL_CLOEXEC)),
      wakeup_fd_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)),
      timer_fd_(::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC)),
      loop_thread_id_(std::this_thread::get_id()),
      timer_wheel_(steady_ns()) {
    if (epoll_fd_.valid() && wakeup_fd_.valid()) {
        add_fd(wakeup_fd_.get(), EPOLLIN, [this](uint32_t) { handle_wakeup(); });
    }
    if (epoll_fd_.valid() && timer_fd_.valid()) {
        add_fd(timer_fd_.get(), EPOLLIN, [this](uint32_t) { handle_timer(); });
    }
}

EventLoop::~EventLoop() {
    disable_signal_shutdown();
}

Status EventLoop::add_fd(int fd, uint32_t events, FdCallback cb) {
    if (!epoll_fd_.valid() || fd < 0) {
        return Status::error(ErrorCode::kInvalidArgument, "invalid fd or epoll");
    }
    auto ch = std::make_shared<Channel>();
    ch->fd = fd;
    ch->events = events | EPOLLET;
    ch->cb = std::move(cb);
    ch->alive = true;

    struct epoll_event ev {};
    ev.events = ch->events;
    ev.data.ptr = ch.get();

    if (::epoll_ctl(epoll_fd_.get(), EPOLL_CTL_ADD, fd, &ev) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    channels_[fd] = std::move(ch);
    return Status::ok();
}

Status EventLoop::update_fd(int fd, uint32_t events) {
    auto it = channels_.find(fd);
    if (it == channels_.end() || !it->second->alive) {
        return Status::error(ErrorCode::kNotFound, "fd not registered");
    }
    it->second->events = events | EPOLLET;

    struct epoll_event ev {};
    ev.events = it->second->events;
    ev.data.ptr = it->second.get();

    if (::epoll_ctl(epoll_fd_.get(), EPOLL_CTL_MOD, fd, &ev) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    return Status::ok();
}

void EventLoop::remove_fd(int fd) {
    auto it = channels_.find(fd);
    if (it == channels_.end()) {
        return;
    }
    ::epoll_ctl(epoll_fd_.get(), EPOLL_CTL_DEL, fd, nullptr);
    it->second->alive = false;
    if (dispatching_) {
        dead_channels_.push_back(std::move(it->second));
    }
    channels_.erase(it);
}

void EventLoop::run_in_loop(Task task) {
    if (is_in_loop_thread()) {
        task();
        return;
    }
    queue_in_loop(std::move(task));
}

void EventLoop::queue_in_loop(Task task) {
    {
        std::lock_guard<std::mutex> lock(tasks_mtx_);
        pending_tasks_.push_back(std::move(task));
    }
    wakeup();
}

void EventLoop::wakeup() {
    if (!wakeup_fd_.valid()) return;
    uint64_t one = 1;
    ssize_t n = ::write(wakeup_fd_.get(), &one, sizeof(one));
    (void)n;
}

TimerId EventLoop::run_after(int64_t delay_ms, TimerCallback cb) {
    TimerId id = timer_wheel_.add_once(delay_ms, steady_ns(), std::move(cb));
    arm_timerfd();
    return id;
}

TimerId EventLoop::run_every(int64_t interval_ms, TimerCallback cb) {
    TimerId id = timer_wheel_.add_periodic(interval_ms, steady_ns(), std::move(cb));
    arm_timerfd();
    return id;
}

bool EventLoop::cancel_timer(TimerId id) {
    bool ok = timer_wheel_.cancel(id);
    arm_timerfd();
    return ok;
}

Status EventLoop::enable_signal_shutdown(SignalCallback cb) {
    if (signal_enabled_) {
        signal_cb_ = std::move(cb);
        return Status::ok();
    }
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGTERM);
    sigaddset(&mask, SIGINT);

    if (::pthread_sigmask(SIG_BLOCK, &mask, &saved_sigmask_) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }

    int sfd = ::signalfd(-1, &mask, SFD_NONBLOCK | SFD_CLOEXEC);
    if (sfd < 0) {
        ::pthread_sigmask(SIG_SETMASK, &saved_sigmask_, nullptr);
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    signal_fd_.reset(sfd);
    signal_cb_ = std::move(cb);
    signal_enabled_ = true;

    return add_fd(signal_fd_.get(), EPOLLIN, [this](uint32_t) { handle_signal(); });
}

void EventLoop::disable_signal_shutdown() {
    if (!signal_enabled_) {
        return;
    }
    if (signal_fd_.valid()) {
        remove_fd(signal_fd_.get());
        signal_fd_.reset();
    }
    ::pthread_sigmask(SIG_SETMASK, &saved_sigmask_, nullptr);
    signal_enabled_ = false;
    signal_cb_ = nullptr;
}

void EventLoop::handle_wakeup() {
    uint64_t val = 0;
    while (::read(wakeup_fd_.get(), &val, sizeof(val)) > 0) {
    }
}

void EventLoop::handle_timer() {
    uint64_t expirations = 0;
    while (::read(timer_fd_.get(), &expirations, sizeof(expirations)) > 0) {
    }
    timer_wheel_.tick(steady_ns());
    arm_timerfd();
}

void EventLoop::handle_signal() {
    struct signalfd_siginfo fdsi {};
    while (::read(signal_fd_.get(), &fdsi, sizeof(fdsi)) == sizeof(fdsi)) {
        EDGE_LOG_INFO("Received signal %u, stopping event loop", fdsi.ssi_signo);
        if (signal_cb_) {
            signal_cb_(static_cast<int>(fdsi.ssi_signo));
        }
        stop();
    }
}

void EventLoop::arm_timerfd() {
    if (!timer_fd_.valid()) return;
    const int64_t next_ns = timer_wheel_.next_expiry_ns();
    struct itimerspec its {};
    if (next_ns > 0) {
        its.it_value.tv_sec = static_cast<time_t>(next_ns / 1000000000LL);
        its.it_value.tv_nsec = static_cast<long>(next_ns % 1000000000LL);
        if (its.it_value.tv_sec == 0 && its.it_value.tv_nsec == 0) {
            its.it_value.tv_nsec = 1;
        }
        ::timerfd_settime(timer_fd_.get(), TFD_TIMER_ABSTIME, &its, nullptr);
    } else {
        ::timerfd_settime(timer_fd_.get(), 0, &its, nullptr);
    }
}

void EventLoop::drain_pending_tasks() {
    std::vector<Task> tasks;
    {
        std::lock_guard<std::mutex> lock(tasks_mtx_);
        tasks.swap(pending_tasks_);
    }
    for (auto& t : tasks) {
        if (t) t();
    }
}

void EventLoop::cleanup_dead_channels() {
    dead_channels_.clear();
}

void EventLoop::poll_once(int timeout_ms) {
    loop_thread_id_.store(std::this_thread::get_id(), std::memory_order_release);
    arm_timerfd();

    constexpr int kMaxEvents = 64;
    struct epoll_event events[kMaxEvents];
    int n = ::epoll_wait(epoll_fd_.get(), events, kMaxEvents, timeout_ms);
    if (n < 0) {
        if (errno == EINTR) {
            drain_pending_tasks();
            return;
        }
        EDGE_LOG_ERROR("epoll_wait failed: %s", std::strerror(errno));
        return;
    }

    {
        struct DispatchGuard {
            bool& flag;
            EventLoop* self;
            ~DispatchGuard() {
                flag = false;
                self->cleanup_dead_channels();
            }
        } guard{dispatching_, this};

        dispatching_ = true;
        for (int i = 0; i < n; ++i) {
            auto* ch = static_cast<Channel*>(events[i].data.ptr);
            if (ch && ch->alive && ch->cb) {
                ch->cb(events[i].events);
            }
        }
    }

    drain_pending_tasks();
    timer_wheel_.tick(steady_ns());
    arm_timerfd();
}

void EventLoop::run() {
    loop_thread_id_.store(std::this_thread::get_id(), std::memory_order_release);
    while (!stopped_.load(std::memory_order_acquire)) {
        poll_once(-1);
    }
}

void EventLoop::stop() {
    stopped_.store(true, std::memory_order_release);
    wakeup();
}

}  // namespace edge_ipc
