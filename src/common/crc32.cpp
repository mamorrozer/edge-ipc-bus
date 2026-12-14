#include "edge_ipc/common/crc32.hpp"

#include <array>

namespace edge_ipc {
namespace {

constexpr std::array<uint32_t, 256> make_crc32_table() noexcept {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1U) ? (0xEDB88320U ^ (c >> 1U)) : (c >> 1U);
        }
        table[i] = c;
    }
    return table;
}

constexpr std::array<uint32_t, 256> kCrc32Table = make_crc32_table();

}  // namespace

uint32_t crc32_update(uint32_t running_crc, const void* data, size_t len) noexcept {
    if (data == nullptr || len == 0) {
        return running_crc;
    }
    const auto* bytes = static_cast<const uint8_t*>(data);
    uint32_t c = running_crc ^ 0xFFFFFFFFU;
    for (size_t i = 0; i < len; ++i) {
        c = kCrc32Table[(c ^ bytes[i]) & 0xFFU] ^ (c >> 8U);
    }
    return c ^ 0xFFFFFFFFU;
}

}  // namespace edge_ipc
