#include "edge_ipc/shm/shm_pool.hpp"
#include "edge_ipc/common/crc32.hpp"
#include "edge_ipc/common/time.hpp"

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <unistd.h>

namespace edge_ipc {
namespace {

constexpr uint64_t pack_sg(uint32_t gen, SlotState st) noexcept {
    return (static_cast<uint64_t>(gen) << 32) | static_cast<uint32_t>(st);
}

constexpr uint32_t sg_gen(uint64_t sg) noexcept {
    return static_cast<uint32_t>(sg >> 32);
}

constexpr SlotState sg_state(uint64_t sg) noexcept {
    return static_cast<SlotState>(static_cast<uint32_t>(sg));
}

}  // namespace

bool is_pid_alive(int32_t pid) noexcept {
    if (pid <= 0) return false;
    bool eperm = false;
    if (::kill(static_cast<pid_t>(pid), 0) != 0) {
        if (errno == ESRCH) return false;
        if (errno == EPERM) eperm = true;
    }
    // Check /proc/<pid>/stat so zombie ('Z') processes waiting for waitpid()
    // are accurately treated as dead.
    char path[64];
    std::snprintf(path, sizeof(path), "/proc/%d/stat", pid);
    FILE* fp = std::fopen(path, "r");
    if (!fp) {
        // If EPERM was returned and /proc is inaccessible (e.g. hidepid), treat as alive.
        return eperm && errno != ENOENT;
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
                 uint8_t* data_slab,
                 uint32_t slot_count,
                 uint32_t slot_size,
                 int64_t default_lease_ns) noexcept
    : region_(std::move(region)),
      header_(header),
      metas_(metas),
      data_slab_(data_slab),
      slot_count_(slot_count),
      slot_size_(slot_size),
      default_lease_ns_(default_lease_ns) {}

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

    hdr->magic = 0;
    hdr->version = kVersion;
    hdr->slot_count = slot_count;
    hdr->slot_size = aligned_slot_size;
    hdr->default_lease_ns = std::max<int64_t>(100, default_lease_ms) * 1000000LL;
    hdr->total_allocs.store(0, std::memory_order_relaxed);
    hdr->total_commits.store(0, std::memory_order_relaxed);
    hdr->total_reclaimed.store(0, std::memory_order_relaxed);

    for (uint32_t i = 0; i < slot_count; ++i) {
        metas[i].state_gen.store(pack_sg(1, SlotState::kFree), std::memory_order_relaxed);
        metas[i].owner_pid.store(0, std::memory_order_relaxed);
        metas[i].lease_deadline_ns.store(0, std::memory_order_relaxed);
        metas[i].ref_count.store(0, std::memory_order_relaxed);
        metas[i].payload_len.store(0, std::memory_order_relaxed);
        metas[i].payload_crc32.store(0, std::memory_order_relaxed);
        metas[i].reserved = 0;
    }
    __atomic_store_n(&hdr->magic, kMagic, __ATOMIC_RELEASE);

    return std::shared_ptr<ShmPool>(new ShmPool(
        std::move(region), hdr, metas, slab, slot_count, aligned_slot_size, hdr->default_lease_ns));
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
    const uint32_t magic = __atomic_load_n(&hdr->magic, __ATOMIC_ACQUIRE);

    const uint32_t sc = hdr->slot_count;
    const uint32_t ss = hdr->slot_size;
    const int64_t def_lease = hdr->default_lease_ns > 0 ? hdr->default_lease_ns : 5000000000LL;
    if (magic != kMagic || hdr->version != kVersion || sc == 0 || ss == 0) {
        return Status::error(ErrorCode::kProtocolError, "invalid shm pool header");
    }

    const size_t expected_size =
        sizeof(ShmPoolHeader) +
        static_cast<size_t>(sc) * sizeof(SlotMeta) +
        static_cast<size_t>(sc) * ss;
    if (region->size() < expected_size) {
        return Status::error(ErrorCode::kProtocolError, "shm region truncated");
    }

    auto* metas = reinterpret_cast<SlotMeta*>(base + sizeof(ShmPoolHeader));
    auto* slab = base + sizeof(ShmPoolHeader) +
                 static_cast<size_t>(sc) * sizeof(SlotMeta);

    return std::shared_ptr<ShmPool>(
        new ShmPool(std::move(region), hdr, metas, slab, sc, ss, def_lease));
}

uint8_t* ShmPool::slot_ptr(uint32_t idx) noexcept {
    return data_slab_ + static_cast<size_t>(idx) * slot_size_;
}

Result<WriteLease> ShmPool::try_allocate(size_t required_len, int64_t lease_ms) {
    if (required_len > slot_size_) {
        return Status::error(ErrorCode::kFrameTooLarge, "payload exceeds shm slot_size");
    }

    const uint32_t count = slot_count_;
    const int64_t lease_ns =
        lease_ms > 0 ? (lease_ms * 1000000LL) : default_lease_ns_;
    const int32_t self_pid = static_cast<int32_t>(::getpid());

    for (int attempt = 0; attempt < 2; ++attempt) {
        const uint32_t start = alloc_cursor_.fetch_add(1, std::memory_order_relaxed) % count;
        for (uint32_t offset = 0; offset < count; ++offset) {
            const uint32_t idx = (start + offset) % count;
            SlotMeta& m = metas_[idx];
            uint64_t sg = m.state_gen.load(std::memory_order_acquire);
            if (sg_state(sg) != SlotState::kFree) {
                continue;
            }
            const uint32_t gen = sg_gen(sg);
            if (m.state_gen.compare_exchange_strong(
                    sg, pack_sg(gen, SlotState::kWriting),
                    std::memory_order_acquire, std::memory_order_relaxed)) {
                m.owner_pid.store(self_pid, std::memory_order_relaxed);
                m.lease_deadline_ns.store(steady_ns() + lease_ns, std::memory_order_relaxed);
                m.ref_count.store(0, std::memory_order_relaxed);
                m.payload_len.store(0, std::memory_order_relaxed);
                m.payload_crc32.store(0, std::memory_order_relaxed);

                header_->total_allocs.fetch_add(1, std::memory_order_relaxed);

                WriteLease lease;
                lease.slot_idx = idx;
                lease.generation = gen;
                lease.data = slot_ptr(idx);
                lease.capacity = slot_size_;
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
    if (!lease.active || lease.slot_idx >= slot_count_) {
        return Status::error(ErrorCode::kInvalidArgument, "inactive write lease");
    }
    if (actual_len > slot_size_) {
        return Status::error(ErrorCode::kFrameTooLarge, "actual_len exceeds slot_size");
    }
    SlotMeta& m = metas_[lease.slot_idx];
    uint64_t expected_sg = pack_sg(lease.generation, SlotState::kWriting);
    if (!m.state_gen.compare_exchange_strong(
            expected_sg, pack_sg(lease.generation, SlotState::kCommitting),
            std::memory_order_acq_rel, std::memory_order_acquire)) {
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
        m.state_gen.store(pack_sg(lease.generation + 1, SlotState::kFree),
                          std::memory_order_release);
    } else {
        m.ref_count.store(consumer_refs, std::memory_order_relaxed);
        m.lease_deadline_ns.store(steady_ns() + default_lease_ns_,
                                  std::memory_order_relaxed);
        m.state_gen.store(pack_sg(lease.generation, SlotState::kReady),
                          std::memory_order_release);
    }

    header_->total_commits.fetch_add(1, std::memory_order_relaxed);
    lease.active = false;
    return Status::ok();
}

void ShmPool::abort_write(WriteLease& lease) {
    if (!lease.active || lease.slot_idx >= slot_count_) {
        lease.active = false;
        return;
    }
    SlotMeta& m = metas_[lease.slot_idx];
    uint64_t expected_sg = pack_sg(lease.generation, SlotState::kWriting);
    if (m.state_gen.compare_exchange_strong(
            expected_sg, pack_sg(lease.generation, SlotState::kReclaiming),
            std::memory_order_acq_rel, std::memory_order_relaxed)) {
        m.owner_pid.store(0, std::memory_order_relaxed);
        m.lease_deadline_ns.store(0, std::memory_order_relaxed);
        m.ref_count.store(0, std::memory_order_relaxed);
        m.state_gen.store(pack_sg(lease.generation + 1, SlotState::kFree),
                          std::memory_order_release);
    }
    lease.active = false;
}

Result<ReadLease> ShmPool::acquire_read(uint32_t slot_idx,
                                        uint32_t expected_gen,
                                        int64_t lease_ms) {
    if (slot_idx >= slot_count_) {
        return Status::error(ErrorCode::kInvalidArgument, "slot_idx out of range");
    }
    SlotMeta& m = metas_[slot_idx];
    uint64_t sg = m.state_gen.load(std::memory_order_acquire);
    if (sg_gen(sg) != expected_gen) {
        return Status::error(ErrorCode::kLeaseExpired, "slot generation mismatch (ABA)");
    }
    SlotState st = sg_state(sg);
    if (st != SlotState::kReady && st != SlotState::kReading) {
        return Status::error(ErrorCode::kLeaseExpired, "slot not readable");
    }

    if (st == SlotState::kReady) {
        uint64_t expected_ready = pack_sg(expected_gen, SlotState::kReady);
        m.state_gen.compare_exchange_strong(
            expected_ready, pack_sg(expected_gen, SlotState::kReading),
            std::memory_order_acq_rel, std::memory_order_acquire);
        sg = m.state_gen.load(std::memory_order_acquire);
        if (sg_gen(sg) != expected_gen ||
            (sg_state(sg) != SlotState::kReady && sg_state(sg) != SlotState::kReading)) {
            return Status::error(ErrorCode::kLeaseExpired, "slot generation changed during acquire");
        }
    }

    const int64_t lease_ns =
        lease_ms > 0 ? (lease_ms * 1000000LL) : default_lease_ns_;
    if (sg_gen(m.state_gen.load(std::memory_order_acquire)) != expected_gen) {
        return Status::error(ErrorCode::kLeaseExpired, "slot reclaimed during acquire");
    }
    m.owner_pid.store(static_cast<int32_t>(::getpid()), std::memory_order_relaxed);
    const int64_t new_deadline = steady_ns() + lease_ns;
    int64_t cur_deadline = m.lease_deadline_ns.load(std::memory_order_relaxed);
    while (new_deadline > cur_deadline) {
        if (m.lease_deadline_ns.compare_exchange_weak(
                cur_deadline, new_deadline,
                std::memory_order_relaxed, std::memory_order_relaxed)) {
            break;
        }
    }

    const uint32_t len = m.payload_len.load(std::memory_order_acquire);
    const uint32_t crc = m.payload_crc32.load(std::memory_order_acquire);
    if (sg_gen(m.state_gen.load(std::memory_order_acquire)) != expected_gen) {
        return Status::error(ErrorCode::kLeaseExpired, "slot reclaimed during acquire");
    }

    ReadLease rl;
    rl.slot_idx = slot_idx;
    rl.generation = expected_gen;
    rl.data = slot_ptr(slot_idx);
    rl.len = len;
    rl.crc32 = crc;
    rl.active = true;
    return rl;
}

void ShmPool::release_read(ReadLease& lease) {
    if (!lease.active || lease.slot_idx >= slot_count_) {
        lease.active = false;
        return;
    }
    drop_refs(lease.slot_idx, lease.generation, 1);
    lease.active = false;
}

bool ShmPool::add_refs(uint32_t slot_idx, uint32_t expected_gen, uint32_t count) {
    if (slot_idx >= slot_count_ || count == 0) return false;
    SlotMeta& m = metas_[slot_idx];
    uint32_t prev = m.ref_count.load(std::memory_order_acquire);
    while (prev > 0) {
        const uint64_t sg = m.state_gen.load(std::memory_order_acquire);
        const SlotState st = sg_state(sg);
        if (sg_gen(sg) != expected_gen ||
            (st != SlotState::kReady && st != SlotState::kReading)) {
            return false;
        }
        if (m.ref_count.compare_exchange_weak(
                prev, prev + count,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            return true;
        }
    }
    return false;
}

void ShmPool::drop_refs(uint32_t slot_idx, uint32_t expected_gen, uint32_t count) {
    if (slot_idx >= slot_count_ || count == 0) return;
    SlotMeta& m = metas_[slot_idx];
    const uint64_t sg0 = m.state_gen.load(std::memory_order_acquire);
    if (sg_gen(sg0) != expected_gen) {
        return;
    }
    uint32_t prev = m.ref_count.load(std::memory_order_acquire);
    while (prev > 0) {
        if (sg_gen(m.state_gen.load(std::memory_order_acquire)) != expected_gen) {
            return;
        }
        const uint32_t next = (prev > count) ? (prev - count) : 0;
        if (m.ref_count.compare_exchange_weak(
                prev, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
            if (next == 0) {
                uint64_t sg = m.state_gen.load(std::memory_order_acquire);
                SlotState st = sg_state(sg);
                while (sg_gen(sg) == expected_gen &&
                       (st == SlotState::kReady || st == SlotState::kReading)) {
                    if (m.state_gen.compare_exchange_weak(
                            sg, pack_sg(expected_gen, SlotState::kReclaiming),
                            std::memory_order_acq_rel, std::memory_order_acquire)) {
                        m.owner_pid.store(0, std::memory_order_relaxed);
                        m.lease_deadline_ns.store(0, std::memory_order_relaxed);
                        m.payload_len.store(0, std::memory_order_relaxed);
                        m.payload_crc32.store(0, std::memory_order_relaxed);
                        m.state_gen.store(pack_sg(expected_gen + 1, SlotState::kFree),
                                          std::memory_order_release);
                        break;
                    }
                    st = sg_state(sg);
                }
            }
            break;
        }
    }
}

bool ShmPool::try_reclaim_slot(uint32_t idx, int64_t now_ns, int32_t target_pid) {
    SlotMeta& m = metas_[idx];
    uint64_t sg = m.state_gen.load(std::memory_order_acquire);
    const SlotState st = sg_state(sg);
    if (st == SlotState::kFree ||
        st == SlotState::kReclaiming ||
        st == SlotState::kCommitting) {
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

    const uint32_t gen = sg_gen(sg);
    if (!m.state_gen.compare_exchange_strong(
            sg, pack_sg(gen, SlotState::kReclaiming),
            std::memory_order_acq_rel, std::memory_order_relaxed)) {
        return false;
    }

    m.owner_pid.store(0, std::memory_order_relaxed);
    m.lease_deadline_ns.store(0, std::memory_order_relaxed);
    m.ref_count.store(0, std::memory_order_relaxed);
    m.payload_len.store(0, std::memory_order_relaxed);
    m.payload_crc32.store(0, std::memory_order_relaxed);
    m.state_gen.store(pack_sg(gen + 1, SlotState::kFree), std::memory_order_release);

    header_->total_reclaimed.fetch_add(1, std::memory_order_relaxed);
    return true;
}

size_t ShmPool::reclaim_orphans(int64_t now_ns) {
    if (now_ns <= 0) {
        now_ns = steady_ns();
    }
    size_t count = 0;
    for (uint32_t i = 0; i < slot_count_; ++i) {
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
    for (uint32_t i = 0; i < slot_count_; ++i) {
        if (try_reclaim_slot(i, now_ns, pid)) {
            ++count;
        }
    }
    return count;
}

size_t ShmPool::count_free_slots() const noexcept {
    size_t free_count = 0;
    for (uint32_t i = 0; i < slot_count_; ++i) {
        if (sg_state(metas_[i].state_gen.load(std::memory_order_acquire)) ==
            SlotState::kFree) {
            ++free_count;
        }
    }
    return free_count;
}

}  // namespace edge_ipc
