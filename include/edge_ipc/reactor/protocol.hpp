#pragma once

#include "edge_ipc/common/status.hpp"
#include "edge_ipc/reactor/byte_buffer.hpp"

#include <cstddef>
#include <cstdint>
#include <vector>

namespace edge_ipc {

constexpr uint32_t kFrameMagic = 0x45495043U;  // "EIPC"
constexpr uint8_t kFrameVersion = 1;
constexpr size_t kFrameHeaderSize = 24;
constexpr uint32_t kDefaultMaxPayloadSize = 16U * 1024U * 1024U;  // 16 MiB

enum class FrameType : uint8_t {
    kHello = 1,
    kHelloAck = 2,
    kPublish = 3,
    kSubscribe = 4,
    kUnsubscribe = 5,
    kRpcReq = 6,
    kRpcResp = 7,
    kHeartbeat = 8,
    kHeartbeatAck = 9,
    kShmRegister = 10,
    kShmAttach = 11,
    kShmPublish = 12,
    kShmNotify = 13,
    kAdminReq = 14,
    kAdminResp = 15,
    kError = 16,
    kRpcRegister = 17,
};

enum FrameFlags : uint16_t {
    kFlagNone = 0,
    kFlagHasFd = 1U << 0,
    kFlagZeroCopy = 1U << 1,
    kFlagOneway = 1U << 2,
};

struct FrameHeader {
    uint32_t magic{kFrameMagic};
    uint8_t version{kFrameVersion};
    FrameType type{FrameType::kHello};
    uint16_t flags{kFlagNone};
    uint64_t req_id{0};
    uint32_t payload_len{0};
    uint32_t crc32{0};
};

struct Frame {
    FrameHeader header;
    std::vector<uint8_t> payload;
};

class FrameCodec {
public:
    static std::vector<uint8_t> encode(FrameType type,
                                       uint16_t flags,
                                       uint64_t req_id,
                                       const void* payload,
                                       uint32_t payload_len);

    static std::vector<uint8_t> encode(FrameType type,
                                       uint16_t flags,
                                       uint64_t req_id,
                                       const std::vector<uint8_t>& payload) {
        return encode(type, flags, req_id,
                      payload.empty() ? nullptr : payload.data(),
                      static_cast<uint32_t>(payload.size()));
    }
};

enum class DecodeResult : uint8_t {
    kOk = 0,
    kNeedMore = 1,
    kError = 2,
};

class FrameDecoder {
public:
    explicit FrameDecoder(uint32_t max_payload_size = kDefaultMaxPayloadSize) noexcept
        : max_payload_size_(max_payload_size) {}

    DecodeResult decode(ByteBuffer& buf, Frame& out, Status& err) const;

    uint32_t max_payload_size() const noexcept { return max_payload_size_; }

private:
    uint32_t max_payload_size_;
};

// Explicit little-endian serialization helpers for control-plane payloads.
void write_u16_le(std::vector<uint8_t>& out, uint16_t v);
void write_u32_le(std::vector<uint8_t>& out, uint32_t v);
void write_u64_le(std::vector<uint8_t>& out, uint64_t v);
void write_str_u16(std::vector<uint8_t>& out, const std::string& s);
void write_bytes_u32(std::vector<uint8_t>& out, const void* data, uint32_t len);

bool read_u16_le(const uint8_t*& p, size_t& rem, uint16_t& v) noexcept;
bool read_u32_le(const uint8_t*& p, size_t& rem, uint32_t& v) noexcept;
bool read_u64_le(const uint8_t*& p, size_t& rem, uint64_t& v) noexcept;
bool read_str_u16(const uint8_t*& p, size_t& rem, std::string& s);
bool read_bytes_u32(const uint8_t*& p, size_t& rem, std::vector<uint8_t>& out);

}  // namespace edge_ipc
