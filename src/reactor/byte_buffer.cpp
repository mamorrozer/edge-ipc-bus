#include "edge_ipc/reactor/byte_buffer.hpp"

#include <algorithm>
#include <cstring>

namespace edge_ipc {

ByteBuffer::ByteBuffer(size_t initial_capacity, size_t max_capacity)
    : buf_(std::max<size_t>(initial_capacity, 64)),
      max_capacity_(std::max(max_capacity, initial_capacity)) {}

void ByteBuffer::compact() noexcept {
    if (read_pos_ == 0) {
        return;
    }
    const size_t readable = readable_bytes();
    if (readable > 0) {
        std::memmove(buf_.data(), buf_.data() + read_pos_, readable);
    }
    read_pos_ = 0;
    write_pos_ = readable;
}

bool ByteBuffer::ensure_writable(size_t len) {
    if (writable_bytes() >= len) {
        return true;
    }
    if (read_pos_ > 0 && writable_bytes() + read_pos_ >= len) {
        compact();
        return true;
    }
    const size_t readable = readable_bytes();
    if (readable + len > max_capacity_) {
        return false;
    }
    compact();
    size_t new_cap = buf_.size();
    while (new_cap < readable + len) {
        size_t doubled = new_cap * 2;
        if (doubled <= new_cap || doubled > max_capacity_) {
            new_cap = max_capacity_;
            break;
        }
        new_cap = doubled;
    }
    if (new_cap < readable + len) {
        return false;
    }
    buf_.resize(new_cap);
    return true;
}

void ByteBuffer::commit_write(size_t len) noexcept {
    const size_t avail = writable_bytes();
    write_pos_ += std::min(len, avail);
}

bool ByteBuffer::append(const void* data, size_t len) {
    if (len == 0) {
        return true;
    }
    if (data == nullptr) {
        return false;
    }
    if (!ensure_writable(len)) {
        return false;
    }
    std::memcpy(buf_.data() + write_pos_, data, len);
    write_pos_ += len;
    return true;
}

void ByteBuffer::consume(size_t len) noexcept {
    const size_t readable = readable_bytes();
    if (len >= readable) {
        read_pos_ = 0;
        write_pos_ = 0;
    } else {
        read_pos_ += len;
        if (read_pos_ > buf_.size() / 2 && read_pos_ > 4096) {
            compact();
        }
    }
}

}  // namespace edge_ipc
