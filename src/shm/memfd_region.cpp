#include "edge_ipc/shm/memfd_region.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace edge_ipc {

MemfdRegion::MemfdRegion(UniqueFd fd, void* data, size_t size, std::string shm_name, bool unlink_on_destroy) noexcept
    : fd_(std::move(fd)),
      data_(data),
      size_(size),
      shm_name_(std::move(shm_name)),
      unlink_on_destroy_(unlink_on_destroy) {}

MemfdRegion::~MemfdRegion() {
    if (data_ != nullptr && size_ > 0) {
        ::munmap(data_, size_);
        data_ = nullptr;
    }
    if (unlink_on_destroy_ && !shm_name_.empty()) {
        ::shm_unlink(shm_name_.c_str());
    }
}

MemfdRegion::MemfdRegion(MemfdRegion&& other) noexcept
    : fd_(std::move(other.fd_)),
      data_(other.data_),
      size_(other.size_),
      shm_name_(std::move(other.shm_name_)),
      unlink_on_destroy_(other.unlink_on_destroy_) {
    other.data_ = nullptr;
    other.size_ = 0;
    other.unlink_on_destroy_ = false;
}

MemfdRegion& MemfdRegion::operator=(MemfdRegion&& other) noexcept {
    if (this != &other) {
        if (data_ != nullptr && size_ > 0) {
            ::munmap(data_, size_);
        }
        if (unlink_on_destroy_ && !shm_name_.empty()) {
            ::shm_unlink(shm_name_.c_str());
        }
        fd_ = std::move(other.fd_);
        data_ = other.data_;
        size_ = other.size_;
        shm_name_ = std::move(other.shm_name_);
        unlink_on_destroy_ = other.unlink_on_destroy_;
        other.data_ = nullptr;
        other.size_ = 0;
        other.unlink_on_destroy_ = false;
    }
    return *this;
}

Result<std::unique_ptr<MemfdRegion>> MemfdRegion::create_memfd(const std::string& name, size_t size) {
    if (size == 0) {
        return Status::error(ErrorCode::kInvalidArgument, "memfd size must be > 0");
    }
    int raw_fd = ::memfd_create(name.c_str(), MFD_CLOEXEC);
    if (raw_fd < 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    UniqueFd fd(raw_fd);
    if (::ftruncate(fd.get(), static_cast<off_t>(size)) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    void* ptr = ::mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd.get(), 0);
    if (ptr == MAP_FAILED) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    return std::unique_ptr<MemfdRegion>(new MemfdRegion(std::move(fd), ptr, size));
}

Result<std::unique_ptr<MemfdRegion>> MemfdRegion::attach_fd(UniqueFd fd) {
    if (!fd.valid()) {
        return Status::error(ErrorCode::kInvalidArgument, "invalid fd for attach");
    }
    struct stat st {};
    if (::fstat(fd.get(), &st) != 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    if (st.st_size <= 0) {
        return Status::error(ErrorCode::kInvalidArgument, "shared memory fd has zero size");
    }
    const size_t size = static_cast<size_t>(st.st_size);
    void* ptr = ::mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd.get(), 0);
    if (ptr == MAP_FAILED) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    return std::unique_ptr<MemfdRegion>(new MemfdRegion(std::move(fd), ptr, size));
}

Result<std::unique_ptr<MemfdRegion>> MemfdRegion::create_posix_shm(const std::string& name, size_t size) {
    if (name.empty() || name[0] != '/' || size == 0) {
        return Status::error(ErrorCode::kInvalidArgument, "posix shm name must start with '/' and size > 0");
    }
    ::shm_unlink(name.c_str());
    int raw_fd = ::shm_open(name.c_str(), O_CREAT | O_RDWR | O_EXCL, 0600);
    if (raw_fd < 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    UniqueFd fd(raw_fd);
    if (::ftruncate(fd.get(), static_cast<off_t>(size)) != 0) {
        ::shm_unlink(name.c_str());
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    void* ptr = ::mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd.get(), 0);
    if (ptr == MAP_FAILED) {
        ::shm_unlink(name.c_str());
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    return std::unique_ptr<MemfdRegion>(new MemfdRegion(std::move(fd), ptr, size, name, true));
}

Result<std::unique_ptr<MemfdRegion>> MemfdRegion::open_posix_shm(const std::string& name) {
    if (name.empty() || name[0] != '/') {
        return Status::error(ErrorCode::kInvalidArgument, "posix shm name must start with '/'");
    }
    int raw_fd = ::shm_open(name.c_str(), O_RDWR, 0600);
    if (raw_fd < 0) {
        return Status::error(ErrorCode::kSysError, std::strerror(errno));
    }
    return attach_fd(UniqueFd(raw_fd));
}

void MemfdRegion::unlink_posix_shm(const std::string& name) noexcept {
    if (!name.empty()) {
        ::shm_unlink(name.c_str());
    }
}

}  // namespace edge_ipc
