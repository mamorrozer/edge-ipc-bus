#include "edge_ipc/reactor/timer_wheel.hpp"

#include <algorithm>

namespace edge_ipc {

TimerWheel::TimerWheel(int64_t start_ns)
    : current_tick_ns_(start_ns), slots_(kNumSlots) {}

TimerId TimerWheel::add_once(int64_t delay_ms, int64_t now_ns, TimerCallback cb) {
    const int64_t clamped_ms = std::max<int64_t>(0, delay_ms);
    Entry e;
    e.id = next_id_++;
    e.expiry_ns = now_ns + clamped_ms * kTickNs;
    e.interval_ns = 0;
    e.cb = std::move(cb);
    insert_entry(std::move(e));
    return e.id;
}

TimerId TimerWheel::add_periodic(int64_t interval_ms, int64_t now_ns, TimerCallback cb) {
    const int64_t clamped_ms = std::max<int64_t>(1, interval_ms);
    Entry e;
    e.id = next_id_++;
    e.interval_ns = clamped_ms * kTickNs;
    e.expiry_ns = now_ns + e.interval_ns;
    e.cb = std::move(cb);
    insert_entry(std::move(e));
    return e.id;
}

void TimerWheel::insert_entry(Entry entry) {
    int64_t delta_ns = entry.expiry_ns - current_tick_ns_;
    if (delta_ns < 0) {
        delta_ns = 0;
    }
    const size_t ticks = static_cast<size_t>((delta_ns + kTickNs - 1) / kTickNs);
    const size_t target_slot = (current_slot_ + ticks) % kNumSlots;
    entry.rounds = ticks / kNumSlots;
    const TimerId id = entry.id;
    slots_[target_slot].push_back(std::move(entry));
    index_[id] = target_slot;
}

bool TimerWheel::cancel(TimerId id) {
    auto it = index_.find(id);
    if (it == index_.end()) {
        return false;
    }
    const size_t slot = it->second;
    index_.erase(it);
    auto& bucket = slots_[slot];
    for (size_t i = 0; i < bucket.size(); ++i) {
        if (bucket[i].id == id) {
            bucket[i] = std::move(bucket.back());
            bucket.pop_back();
            break;
        }
    }
    return true;
}

void TimerWheel::tick(int64_t now_ns) {
    if (now_ns < current_tick_ns_) {
        return;
    }
    std::vector<Entry> due;
    while (current_tick_ns_ <= now_ns) {
        auto& bucket = slots_[current_slot_];
        size_t i = 0;
        while (i < bucket.size()) {
            if (bucket[i].rounds > 0 && bucket[i].expiry_ns > now_ns) {
                --bucket[i].rounds;
                ++i;
            } else if (bucket[i].expiry_ns <= now_ns) {
                Entry e = std::move(bucket[i]);
                bucket[i] = std::move(bucket.back());
                bucket.pop_back();
                index_.erase(e.id);
                due.push_back(std::move(e));
            } else {
                ++i;
            }
        }
        current_slot_ = (current_slot_ + 1) % kNumSlots;
        current_tick_ns_ += kTickNs;
    }

    for (auto& e : due) {
        if (e.cb) {
            e.cb();
        }
        if (e.interval_ns > 0) {
            e.expiry_ns = now_ns + e.interval_ns;
            insert_entry(std::move(e));
        }
    }
}

int64_t TimerWheel::next_expiry_ns() const noexcept {
    if (index_.empty()) {
        return -1;
    }
    int64_t earliest = -1;
    for (const auto& bucket : slots_) {
        for (const auto& e : bucket) {
            if (earliest < 0 || e.expiry_ns < earliest) {
                earliest = e.expiry_ns;
            }
        }
    }
    return earliest;
}

}  // namespace edge_ipc
