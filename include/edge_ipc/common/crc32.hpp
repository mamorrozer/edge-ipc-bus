#pragma once

#include <cstddef>
#include <cstdint>

namespace edge_ipc {

/// Incremental IEEE 802.3 CRC32 (polynomial 0xEDB88320).
uint32_t crc32_update(uint32_t running_crc, const void* data, size_t len) noexcept;

/// Computes IEEE 802.3 CRC32 over a single buffer.
inline uint32_t crc32(const void* data, size_t len) noexcept {
    return crc32_update(0U, data, len);
}

}  // namespace edge_ipc
