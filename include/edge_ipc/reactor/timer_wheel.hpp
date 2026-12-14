#pragma once

#include <cstdint>
#include <functional>
#include <unordered_map>
#include <vector>

namespace edge_ipc {

using TimerId = uint64_t;
using TimerCallback = std::function<void()>;

/// Hashed timing wheel (256 slots, 1 ms tick) with exact next-expiry query
/// so a single Linux timerfd can sleep until the next due timer without spinning.
class TimerWheel {
public:
    static constexpr size_t kNumSlots = 256;
    static constexpr int64_t kTickNs = 1000000LL;  // 1 ms

    explicit TimerWheel(int64_t start_ns);

    TimerId add_once(int64_t delay_ms, int64_t now_ns, TimerCallback cb);
    TimerId add_periodic(int64_t interval_ms, int64_t now_ns, TimerCallback cb);
    bool cancel(TimerId id);

    /// Advances wheel up to `now_ns` and fires all expired callbacks.
    void tick(int64_t now_ns);

    /// Returns absolute monotonic timestamp (ns) of the earliest pending timer,
    /// or -1 if no timers are active.
    int64_t next_expiry_ns() const noexcept;

    size_t active_count() const noexcept { return index_.size(); }

private:
    struct Entry {
        TimerId id{0};
        int64_t expiry_ns{0};
        int64_t interval_ns{0};  // >0 for periodic
        size_t rounds{0};
        TimerCallback cb;
    };

    void insert_entry(Entry entry);

    int64_t current_tick_ns_{0};
    size_t current_slot_{0};
    TimerId next_id_{1};
    std::vector<std::vector<Entry>> slots_;
    std::unordered_map<TimerId, size_t> index_;
};

}  // namespace edge_ipc
