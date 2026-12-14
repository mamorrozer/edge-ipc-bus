#include "edge_ipc/reactor/protocol.hpp"
#include "edge_ipc/common/crc32.hpp"

#include <cstring>

namespace edge_ipc {
namespace {

inline void put_u16_le(uint8_t* dst, uint16_t v) noexcept {
    dst[0] = static_cast<uint8_t>(v & 0xFFU);
    dst[1] = static_cast<uint8_t>((v >> 8U) & 0xFFU);
}

inline void put_u32_le(uint8_t* dst, uint32_t v) noexcept {
    dst[0] = static_cast<uint8_t>(v & 0xFFU);
    dst[1] = static_cast<uint8_t>((v >> 8U) & 0xFFU);
    dst[2] = static_cast<uint8_t>((v >> 16U) & 0xFFU);
    dst[3] = static_cast<uint8_t>((v >> 24U) & 0xFFU);
}

inline void put_u64_le(uint8_t* dst, uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) {
        dst[i] = static_cast<uint8_t>((v >> (8 * i)) & 0xFFU);
    }
}

inline uint16_t get_u16_le(const uint8_t* src) noexcept {
    return static_cast<uint16_t>(src[0]) |
           (static_cast<uint16_t>(src[1]) << 8U);
}

inline uint32_t get_u32_le(const uint8_t* src) noexcept {
    return static_cast<uint32_t>(src[0]) |
           (static_cast<uint32_t>(src[1]) << 8U) |
           (static_cast<uint32_t>(src[2]) << 16U) |
           (static_cast<uint32_t>(src[3]) << 24U);
}

inline uint64_t get_u64_le(const uint8_t* src) noexcept {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= (static_cast<uint64_t>(src[i]) << (8 * i));
    }
    return v;
}

}  // namespace

std::vector<uint8_t> FrameCodec::encode(FrameType type,
                                        uint16_t flags,
                                        uint64_t req_id,
                                        const void* payload,
                                        uint32_t payload_len) {
    std::vector<uint8_t> out(kFrameHeaderSize + payload_len);
    uint8_t* hdr = out.data();

    put_u32_le(hdr + 0, kFrameMagic);
    hdr[4] = kFrameVersion;
    hdr[5] = static_cast<uint8_t>(type);
    put_u16_le(hdr + 6, flags);
    put_u64_le(hdr + 8, req_id);
    put_u32_le(hdr + 16, payload_len);

    if (payload_len > 0 && payload != nullptr) {
        std::memcpy(hdr + kFrameHeaderSize, payload, payload_len);
    }

    uint32_t c = crc32(hdr, 20);
    if (payload_len > 0 && payload != nullptr) {
        c = crc32_update(c, hdr + kFrameHeaderSize, payload_len);
    }
    put_u32_le(hdr + 20, c);
    return out;
}

DecodeResult FrameDecoder::decode(ByteBuffer& buf, Frame& out, Status& err) const {
    if (buf.readable_bytes() < kFrameHeaderSize) {
        return DecodeResult::kNeedMore;
    }

    const uint8_t* p = buf.read_ptr();
    const uint32_t magic = get_u32_le(p + 0);
    if (magic != kFrameMagic) {
        err = Status::error(ErrorCode::kProtocolError, "invalid frame magic");
        return DecodeResult::kError;
    }

    const uint8_t version = p[4];
    if (version != kFrameVersion) {
        err = Status::error(ErrorCode::kProtocolError, "unsupported frame version");
        return DecodeResult::kError;
    }

    const uint8_t raw_type = p[5];
    const uint16_t flags = get_u16_le(p + 6);
    const uint64_t req_id = get_u64_le(p + 8);
    const uint32_t payload_len = get_u32_le(p + 16);
    const uint32_t expected_crc = get_u32_le(p + 20);

    // Reject oversized malicious frame immediately before buffering full payload.
    if (payload_len > max_payload_size_) {
        err = Status::error(ErrorCode::kFrameTooLarge, "frame payload exceeds max_payload_size");
        return DecodeResult::kError;
    }

    const size_t total_len = kFrameHeaderSize + static_cast<size_t>(payload_len);
    if (buf.readable_bytes() < total_len) {
        return DecodeResult::kNeedMore;
    }

    const uint8_t* payload_ptr = p + kFrameHeaderSize;
    uint32_t actual_crc = crc32(p, 20);
    if (payload_len > 0) {
        actual_crc = crc32_update(actual_crc, payload_ptr, payload_len);
    }
    if (actual_crc != expected_crc) {
        err = Status::error(ErrorCode::kCrcMismatch, "frame crc32 mismatch");
        return DecodeResult::kError;
    }

    out.header.magic = magic;
    out.header.version = version;
    out.header.type = static_cast<FrameType>(raw_type);
    out.header.flags = flags;
    out.header.req_id = req_id;
    out.header.payload_len = payload_len;
    out.header.crc32 = expected_crc;

    out.payload.resize(payload_len);
    if (payload_len > 0) {
        std::memcpy(out.payload.data(), payload_ptr, payload_len);
    }

    buf.consume(total_len);
    err = Status::ok();
    return DecodeResult::kOk;
}

void write_u16_le(std::vector<uint8_t>& out, uint16_t v) {
    uint8_t b[2];
    put_u16_le(b, v);
    out.insert(out.end(), b, b + 2);
}

void write_u32_le(std::vector<uint8_t>& out, uint32_t v) {
    uint8_t b[4];
    put_u32_le(b, v);
    out.insert(out.end(), b, b + 4);
}

void write_u64_le(std::vector<uint8_t>& out, uint64_t v) {
    uint8_t b[8];
    put_u64_le(b, v);
    out.insert(out.end(), b, b + 8);
}

void write_str_u16(std::vector<uint8_t>& out, const std::string& s) {
    const uint16_t len = static_cast<uint16_t>(std::min<size_t>(s.size(), 65535U));
    write_u16_le(out, len);
    out.insert(out.end(), s.data(), s.data() + len);
}

void write_bytes_u32(std::vector<uint8_t>& out, const void* data, uint32_t len) {
    write_u32_le(out, len);
    if (len > 0 && data != nullptr) {
        const auto* bytes = static_cast<const uint8_t*>(data);
        out.insert(out.end(), bytes, bytes + len);
    }
}

bool read_u16_le(const uint8_t*& p, size_t& rem, uint16_t& v) noexcept {
    if (rem < 2) return false;
    v = get_u16_le(p);
    p += 2;
    rem -= 2;
    return true;
}

bool read_u32_le(const uint8_t*& p, size_t& rem, uint32_t& v) noexcept {
    if (rem < 4) return false;
    v = get_u32_le(p);
    p += 4;
    rem -= 4;
    return true;
}

bool read_u64_le(const uint8_t*& p, size_t& rem, uint64_t& v) noexcept {
    if (rem < 8) return false;
    v = get_u64_le(p);
    p += 8;
    rem -= 8;
    return true;
}

bool read_str_u16(const uint8_t*& p, size_t& rem, std::string& s) {
    uint16_t len = 0;
    if (!read_u16_le(p, rem, len) || rem < len) {
        return false;
    }
    s.assign(reinterpret_cast<const char*>(p), len);
    p += len;
    rem -= len;
    return true;
}

bool read_bytes_u32(const uint8_t*& p, size_t& rem, std::vector<uint8_t>& out) {
    uint32_t len = 0;
    if (!read_u32_le(p, rem, len) || rem < len) {
        return false;
    }
    out.assign(p, p + len);
    p += len;
    rem -= len;
    return true;
}

}  // namespace edge_ipc
