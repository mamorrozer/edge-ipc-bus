#include "edge_ipc/shm/shm_pool.hpp"
#include "edge_ipc/common/crc32.hpp"
#include "edge_ipc/common/time.hpp"

#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <unistd.h>

namespace edge_ipc {

bool is_pid_alive(int32_t pid) noexcept {
    if (pid <= 0) return false;
    if (::kill(static_cast<pid_t>(pid), 0) != 0) {
        if (errno == ESRCH) return false;
        // EPERM means process exists
    }
    // Check /proc/<pid>/stat so zombie ('Z') processes waiting for waitpid()
    // are accurately treated as dead.
    char path[64];
    std::snprintf(path, sizeof(path), "/proc/%d/stat", pid);
    FILE* fp = std::fopen(path, "r");
    if (!fp) {
        return false;
    }
    char buf[512];
    const size_t n = std::fread(buf, 1, sizeof(buf) - 1, fp);
    std::fclose(fp);
    if (n == 0) {
        return false;
    }
    buf[n] = '\0';
    const char* rparen = std::strrchr(buf, ')');
    if (!rparen || rparen[1] != ' ' || rparen[2] == '\0') {
        return true;
    }
    const char state = rparen[2];
    return state != 'Z' && state != 'X' && state != 'x';
}

ShmPool::ShmPool(std::unique_ptr<MemfdRegion> region,
                 ShmPoolHeader* header,
                 SlotMeta* metas,
                 uint8_t* data_slab) noexcept
    : region_(std::move(region)),
      header_(header),
      metas_(metas),
      data_slab_(data_slab) {}

Result<std::shared_ptr<ShmPool>> ShmPool::create(const std::string& name,
                                                 uint32_t slot_count,
                                                 uint32_t slot_size,
                                                 int64_t default_lease_ms) {
    if (slot_count == 0 || slot_size == 0) {
        return Status::error(ErrorCode::kInvalidArgument, "slot_count and slot_size must be > 0");
    }
    // Align slot_size to 64 bytes
    const uint32_t aligned_slot_size = (slot_size + 63U) & ~63U;
    const size_t header_bytes = sizeof(ShmPoolHeader);
    const size_t meta_bytes = static_cast<size_t>(slot_count) * sizeof(SlotMeta);
    const size_t slab_bytes = static_cast<size_t>(slot_count) * aligned_slot_size;
    const size_t total_bytes = header_bytes + meta_bytes + slab_bytes;

    auto reg_res = MemfdRegion::create_memfd(name, total_bytes);
    if (!reg_res.is_ok()) {
        return reg_res.status();
    }
    auto region = std::move(reg_res.value());
    auto* base = static_cast<uint8_t*>(region->data());

    auto* hdr = reinterpret_cast<ShmPoolHeader*>(base);
    auto* metas = reinterpret_cast<SlotMeta*>(base + header_bytes);
    auto* slab = base + header_bytes + meta_bytes;

    hdr->magic = kMagic;
    hdr->version = kVersion;
    hdr->slot_count = slot_count;
    hdr->slot_size = aligned_slot_size;
    hdr->default_lease_ns = std::max<int64_t>(100, default_lease_ms) * 1000000LL;
    hdr->total_allocs.store(0, std::memory_order_relaxed);
    hdr->total_commits.store(0, std::memory_order_relaxed);
    hdr->total_reclaimed.store(0, std::memory_order_relaxed);

    for (uint32_t i = 0; i < slot_count; ++i) {
        metas[i].state.store(static_cast<uint32_t>(SlotState::kFree), std::memory_order_relaxed);
        metas[i].generation.store(1, std::memory_order_relaxed);
        metas[i].owner_pid.store(0, std::memory_order_relaxed);
        metas[i].lease_deadline_ns.store(0, std::memory_order_relaxed);
        metas[i].ref_count.store(0, std::memory_order_relaxed);
        metas[i].payload_len.store(0, std::memory_order_relaxed);
        metas[i].payload_crc32.store(0, std::memory_order_relaxed);
        metas[i].reserved = 0;
    }
    std::atomic_thread_fence(std::memory_order_release);

    return std::shared_ptr<ShmPool>(new ShmPool(std::move(region), hdr, metas, slab));
}

Result<std::shared_ptr<ShmPool>> ShmPool::attach(UniqueFd fd) {
    auto reg_res = MemfdRegion::attach_fd(std::move(fd));
    if (!reg_res.is_ok()) {
        return reg_res.status();
    }
    auto region = std::move(reg_res.value());
    if (region->size() < sizeof(ShmPoolHeader)) {
        return Status::error(ErrorCode::kProtocolError, "shm region too small for header");
    }

    auto* base = static_cast<uint8_t*>(region->data());
    auto* hdr = reinterpret_cast<ShmPoolHeader*>(base);
    std::atomic_thread_fence(std::memory_order_acquire);

    if (hdr->magic != kMagic || hdr->version != kVersion ||
        hdr->slot_count == 0 || hdr->slot_size == 0) {
        return Status::error(ErrorCode::kProtocolError, "invalid shm pool header");
    }

    const size_t expected_size =
        sizeof(ShmPoolHeader) +
        static_cast<size_t>(hdr->slot_count) * sizeof(SlotMeta) +
        static_cast<size_t>(hdr->slot_count) * hdr->slot_size;
    if (region->size() < expected_size) {
        return Status::error(ErrorCode::kProtocolError, "shm region truncated");
    }

    auto* metas = reinterpret_cast<SlotMeta*>(base + sizeof(ShmPoolHeader));
    auto* slab = base + sizeof(ShmPoolHeader) +
                 static_cast<size_t>(hdr->slot_count) * sizeof(SlotMeta);

    return std::shared_ptr<ShmPool>(new ShmPool(std::move(region), hdr, metas, slab));
}

uint8_t* ShmPool::slot_ptr(uint32_t idx) noexcept {
    return data_slab_ + static_cast<size_t>(idx) * header_->slot_size;
}

Result<WriteLease> ShmPool::try_allocate(size_t required_len, int64_t lease_ms) {
    if (required_len > header_->slot_size) {
        return Status::error(ErrorCode::kFrameTooLarge, "payload exceeds shm slot_size");
    }

    const uint32_t count = header_->slot_count;
    const int64_t lease_ns =
        lease_ms > 0 ? (lease_ms * 1000000LL) : header_->default_lease_ns;
    const int32_t self_pid = static_cast<int32_t>(::getpid());

    for (int attempt = 0; attempt < 2; ++attempt) {
        const uint32_t start = alloc_cursor_.fetch_add(1, std::memory_order_relaxed) % count;
        for (uint32_t offset = 0; offset < count; ++offset) {
            const uint32_t idx = (start + offset) % count;
            SlotMeta& m = metas_[idx];
            uint32_t expected = static_cast<uint32_t>(SlotState::kFree);
            if (m.state.compare_exchange_strong(
                    expected, static_cast<uint32_t>(SlotState::kWriting),
                    std::memory_order_acquire, std::memory_order_relaxed)) {
                m.owner_pid.store(self_pid, std::memory_order_relaxed);
                m.lease_deadline_ns.store(steady_ns() + lease_ns, std::memory_order_relaxed);
                m.ref_count.store(0, std::memory_order_relaxed);
                m.payload_len.store(0, std::memory_order_relaxed);
                m.payload_crc32.store(0, std::memory_order_relaxed);

                header_->total_allocs.fetch_add(1, std::memory_order_relaxed);

                WriteLease lease;
                lease.slot_idx = idx;
                lease.generation = m.generation.load(std::memory_order_acquire);
                lease.data = slot_ptr(idx);
                lease.capacity = header_->slot_size;
                lease.active = true;
                return lease;
            }
        }
        if (attempt == 0) {
            reclaim_orphans();
        }
    }

    return Status::error(ErrorCode::kPoolExhausted, "no free shm slots available");
}

Status ShmPool::commit(WriteLease& lease,
                       uint32_t actual_len,
                       uint32_t consumer_refs,
                       bool compute_crc) {
    if (!lease.active || lease.slot_idx >= header_->slot_count) {
        return Status::error(ErrorCode::kInvalidArgument, "inactive write lease");
    }
    if (actual_len > header_->slot_size) {
        return Status::error(ErrorCode::kFrameTooLarge, "actual_len exceeds slot_size");
    }
    SlotMeta& m = metas_[lease.slot_idx];
    if (m.generation.load(std::memory_order_acquire) != lease.generation) {
        lease.active = false;
        return Status::error(ErrorCode::kLeaseExpired, "write lease was reclaimed");
    }

    const uint32_t crc = compute_crc ? crc32(slot_ptr(lease.slot_idx), actual_len) : 0U;
    m.payload_len.store(actual_len, std::memory_order_relaxed);
    m.payload_crc32.store(crc, std::memory_order_relaxed);

    if (consumer_refs == 0) {
        m.owner_pid.store(0, std::memory_order_relaxed);
        m.lease_deadline_ns.store(0, std::memory_order_relaxed);
        m.ref_count.store(0, std::memory_order_relaxed);
        m.state.store(static_cast<uint32_t>(SlotState::kFree), std::memory_order_release);
    } else {
        m.ref_count.store(consumer_refs, std::memory_order_relaxed);
        m.lease_deadline_ns.store(steady_ns() + header_->default_lease_ns,
                                  std::memory_order_relaxed);
        m.state.store(static_cast<uint32_t>(SlotState::kReady), std::memory_order_release);
    }

    header_->total_commits.fetch_add(1, std::memory_order_relaxed);
    lease.active = false;
    return Status::ok();
}

void ShmPool::abort_write(WriteLease& lease) {
    if (!lease.active || lease.slot_idx >= header_->slot_count) {
        lease.active = false;
        return;
    }
    SlotMeta& m = metas_[lease.slot_idx];
    if (m.generation.load(std::memory_order_acquire) == lease.generation) {
        uint32_t expected = static_cast<uint32_t>(SlotState::kWriting);
        if (m.state.compare_exchange_strong(
                expected, static_cast<uint32_t>(SlotState::kFree),
                std::memory_order_release, std::memory_order_relaxed)) {
            m.owner_pid.store(0, std::memory_order_relaxed);
            m.lease_deadline_ns.store(0, std::memory_order_relaxed);
        }
    }
    lease.active = false;
}

Result<ReadLease> ShmPool::acquire_read(uint32_t slot_idx,
                                        uint32_t expected_gen,
                                        int64_t lease_ms) {
    if (slot_idx >= header_->slot_count) {
        return Status::error(ErrorCode::kInvalidArgument, "slot_idx out of range");
    }
    SlotMeta& m = metas_[slot_idx];
    const uint32_t st = m.state.load(std::memory_order_acquire);
    if (st != static_cast<uint32_t>(SlotState::kReady) &&
        st != static_cast<uint32_t>(SlotState::kReading)) {
        return Status::error(ErrorCode::kLeaseExpired, "slot not readable");
    }
    if (m.generation.load(std::memory_order_acquire) != expected_gen) {
        return Status::error(ErrorCode::kLeaseExpired, "slot generation mismatch (ABA)");
    }

    // Transition READY -> READING if first reader, otherwise remain READING.
    uint32_t expected_ready = static_cast<uint32_t>(SlotState::kReady);
    m.state.compare_exchange_strong(
        expected_ready, static_cast<uint32_t>(SlotState::kReading),
        std::memory_order_acq_rel, std::memory_order_acquire);

    if (m.generation.load(std::memory_order_acquire) != expected_gen) {
        return Status::error(ErrorCode::kLeaseExpired, "slot generation changed during acquire");
    }

    const int64_t lease_ns =
        lease_ms > 0 ? (lease_ms * 1000000LL) : header_->default_lease_ns;
    m.owner_pid.store(static_cast<int32_t>(::getpid()), std::memory_order_relaxed);
    m.lease_deadline_ns.store(steady_ns() + lease_ns, std::memory_order_relaxed);

    ReadLease rl;
    rl.slot_idx = slot_idx;
    rl.generation = expected_gen;
    rl.data = slot_ptr(slot_idx);
    rl.len = m.payload_len.load(std::memory_order_acquire);
    rl.crc32 = m.payload_crc32.load(std::memory_order_acquire);
    rl.active = true;
    return rl;
}

void ShmPool::release_read(ReadLease& lease) {
    if (!lease.active || lease.slot_idx >= header_->slot_count) {
        lease.active = false;
        return;
    }
    drop_refs(lease.slot_idx, lease.generation, 1);
    lease.active = false;
}

bool ShmPool::add_refs(uint32_t slot_idx, uint32_t expected_gen, uint32_t count) {
    if (slot_idx >= header_->slot_count || count == 0) return false;
    SlotMeta& m = metas_[slot_idx];
    if (m.generation.load(std::memory_order_acquire) != expected_gen) {
        return false;
    }
    const uint32_t st = m.state.load(std::memory_order_acquire);
    if (st != static_cast<uint32_t>(SlotState::kReady) &&
        st != static_cast<uint32_t>(SlotState::kReading)) {
        return false;
    }
    m.ref_count.fetch_add(count, std::memory_order_acq_rel);
    return true;
}

void ShmPool::drop_refs(uint32_t slot_idx, uint32_t expected_gen, uint32_t count) {
    if (slot_idx >= header_->slot_count || count == 0) return;
    SlotMeta& m = metas_[slot_idx];
    if (m.generation.load(std::memory_order_acquire) != expected_gen) {
        return;
    }
    uint32_t prev = m.ref_count.load(std::memory_order_acquire);
    while (prev > 0) {
        const uint32_t next = (prev > count) ? (prev - count) : 0;
        if (m.ref_count.compare_exchange_weak(
                prev, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
            if (next == 0) {
                uint32_t st = m.state.load(std::memory_order_acquire);
                if (st == static_cast<uint32_t>(SlotState::kReady) ||
                    st == static_cast<uint32_t>(SlotState::kReading)) {
                    if (m.state.compare_exchange_strong(
                            st, static_cast<uint32_t>(SlotState::kReclaiming),
                            std::memory_order_acq_rel, std::memory_order_relaxed)) {
                        if (m.generation.load(std::memory_order_acquire) == expected_gen) {
                            m.generation.fetch_add(1, std::memory_order_release);
                            m.owner_pid.store(0, std::memory_order_relaxed);
                            m.lease_deadline_ns.store(0, std::memory_order_relaxed);
                            m.payload_len.store(0, std::memory_order_relaxed);
                            m.payload_crc32.store(0, std::memory_order_relaxed);
                            m.state.store(static_cast<uint32_t>(SlotState::kFree),
                                          std::memory_order_release);
                        } else {
                            m.state.store(static_cast<uint32_t>(SlotState::kFree),
                                          std::memory_order_release);
                        }
                    }
                }
            }
            break;
        }
    }
}

bool ShmPool::try_reclaim_slot(uint32_t idx, int64_t now_ns, int32_t target_pid) {
    SlotMeta& m = metas_[idx];
    uint32_t st = m.state.load(std::memory_order_acquire);
    if (st == static_cast<uint32_t>(SlotState::kFree) ||
        st == static_cast<uint32_t>(SlotState::kReclaiming)) {
        return false;
    }

    const int32_t owner = m.owner_pid.load(std::memory_order_acquire);
    const int64_t deadline = m.lease_deadline_ns.load(std::memory_order_acquire);

    bool should_reclaim = false;
    if (target_pid > 0) {
        should_reclaim = (owner == target_pid);
    } else {
        const bool pid_dead = (owner > 0 && !is_pid_alive(owner));
        const bool expired = (deadline > 0 && now_ns > deadline);
        should_reclaim = pid_dead || expired;
    }

    if (!should_reclaim) {
        return false;
    }

    if (!m.state.compare_exchange_strong(
            st, static_cast<uint32_t>(SlotState::kReclaiming),
            std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return false;
    }

    m.generation.fetch_add(1, std::memory_order_release);
    m.owner_pid.store(0, std::memory_order_relaxed);
    m.lease_deadline_ns.store(0, std::memory_order_relaxed);
    m.ref_count.store(0, std::memory_order_relaxed);
    m.payload_len.store(0, std::memory_order_relaxed);
    m.payload_crc32.store(0, std::memory_order_relaxed);
    m.state.store(static_cast<uint32_t>(SlotState::kFree), std::memory_order_release);

    header_->total_reclaimed.fetch_add(1, std::memory_order_relaxed);
    return true;
}

size_t ShmPool::reclaim_orphans(int64_t now_ns) {
    if (now_ns <= 0) {
        now_ns = steady_ns();
    }
    size_t count = 0;
    for (uint32_t i = 0; i < header_->slot_count; ++i) {
        if (try_reclaim_slot(i, now_ns, 0)) {
            ++count;
        }
    }
    return count;
}

size_t ShmPool::reclaim_pid(int32_t pid) {
    if (pid <= 0) return 0;
    const int64_t now_ns = steady_ns();
    size_t count = 0;
    for (uint32_t i = 0; i < header_->slot_count; ++i) {
        if (try_reclaim_slot(i, now_ns, pid)) {
            ++count;
        }
    }
    return count;
}

size_t ShmPool::count_free_slots() const noexcept {
    size_t free_count = 0;
    for (uint32_t i = 0; i < header_->slot_count; ++i) {
        if (metas_[i].state.load(std::memory_order_acquire) ==
            static_cast<uint32_t>(SlotState::kFree)) {
            ++free_count;
        }
    }
    return free_count;
}

}  // namespace edge_ipc
