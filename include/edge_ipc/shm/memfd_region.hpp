#pragma once

#include "edge_ipc/common/noncopyable.hpp"
#include "edge_ipc/common/status.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

namespace edge_ipc {

/// Move-only RAII wrapper around a shared-memory mmap region backed by memfd or POSIX shm.
class MemfdRegion : public NonCopyable {
public:
    MemfdRegion() = default;
    ~MemfdRegion();

    MemfdRegion(MemfdRegion&& other) noexcept;
    MemfdRegion& operator=(MemfdRegion&& other) noexcept;

    /// Creates an anonymous memfd_create region and mmaps it MAP_SHARED.
    static Result<std::unique_ptr<MemfdRegion>> create_memfd(const std::string& name, size_t size);

    /// Attaches to an existing memfd/shm file descriptor (e.g. received via SCM_RIGHTS).
    static Result<std::unique_ptr<MemfdRegion>> attach_fd(UniqueFd fd);

    /// Creates a named POSIX shared-memory object (/dev/shm/<name>) and mmaps it.
    static Result<std::unique_ptr<MemfdRegion>> create_posix_shm(const std::string& name, size_t size);

    /// Opens an existing named POSIX shared-memory object.
    static Result<std::unique_ptr<MemfdRegion>> open_posix_shm(const std::string& name);

    static void unlink_posix_shm(const std::string& name) noexcept;

    void* data() noexcept { return data_; }
    const void* data() const noexcept { return data_; }
    size_t size() const noexcept { return size_; }
    int fd() const noexcept { return fd_.get(); }
    bool valid() const noexcept { return data_ != nullptr && fd_.valid(); }

private:
    MemfdRegion(UniqueFd fd, void* data, size_t size, std::string shm_name = {}, bool unlink_on_destroy = false) noexcept;

    UniqueFd fd_;
    void* data_{nullptr};
    size_t size_{0};
    std::string shm_name_;
    bool unlink_on_destroy_{false};
};

}  // namespace edge_ipc
