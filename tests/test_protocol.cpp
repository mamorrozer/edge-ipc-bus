#include "test_harness.hpp"
#include "edge_ipc/common/crc32.hpp"
#include "edge_ipc/reactor/byte_buffer.hpp"
#include "edge_ipc/reactor/protocol.hpp"

#include <cstring>
#include <string>
#include <vector>

using namespace edge_ipc;

TEST_CASE(crc32_known_vector) {
    const char* s = "123456789";
    EXPECT_EQ(crc32(s, 9), 0xCBF43926U);
}

TEST_CASE(sticky_and_fragmented_1byte_trickle) {
    std::vector<uint8_t> p1 = {1, 2, 3, 4, 5};
    std::vector<uint8_t> p2 = {'h', 'e', 'l', 'l', 'o'};
    auto f1 = FrameCodec::encode(FrameType::kPublish, kFlagNone, 101, p1);
    auto f2 = FrameCodec::encode(FrameType::kRpcReq, kFlagOneway, 202, p2);

    std::vector<uint8_t> stream;
    stream.insert(stream.end(), f1.begin(), f1.end());
    stream.insert(stream.end(), f2.begin(), f2.end());

    ByteBuffer buf(64);
    FrameDecoder decoder;
    std::vector<Frame> decoded;

    for (uint8_t b : stream) {
        ASSERT_TRUE(buf.append(&b, 1));
        while (true) {
            Frame out;
            Status err;
            DecodeResult dr = decoder.decode(buf, out, err);
            if (dr == DecodeResult::kNeedMore) break;
            ASSERT_TRUE(dr == DecodeResult::kOk);
            decoded.push_back(std::move(out));
        }
    }

    EXPECT_EQ(decoded.size(), size_t{2});
    if (decoded.size() == 2) {
        EXPECT_EQ(decoded[0].header.type, FrameType::kPublish);
        EXPECT_EQ(decoded[0].header.req_id, uint64_t{101});
        EXPECT_EQ(decoded[0].payload, p1);

        EXPECT_EQ(decoded[1].header.type, FrameType::kRpcReq);
        EXPECT_EQ(decoded[1].header.flags, kFlagOneway);
        EXPECT_EQ(decoded[1].header.req_id, uint64_t{202});
        EXPECT_EQ(decoded[1].payload, p2);
    }
    EXPECT_EQ(buf.readable_bytes(), size_t{0});
}

TEST_CASE(reject_invalid_magic_and_version) {
    auto f = FrameCodec::encode(FrameType::kHello, kFlagNone, 1, "abc", 3);
    {
        auto bad = f;
        bad[0] ^= 0xFF;
        ByteBuffer buf;
        ASSERT_TRUE(buf.append(bad.data(), bad.size()));
        Frame out;
        Status err;
        EXPECT_EQ(FrameDecoder().decode(buf, out, err), DecodeResult::kError);
        EXPECT_EQ(err.code(), ErrorCode::kProtocolError);
    }
    {
        auto bad = f;
        bad[4] = 99;
        ByteBuffer buf;
        ASSERT_TRUE(buf.append(bad.data(), bad.size()));
        Frame out;
        Status err;
        EXPECT_EQ(FrameDecoder().decode(buf, out, err), DecodeResult::kError);
        EXPECT_EQ(err.code(), ErrorCode::kProtocolError);
    }
}

TEST_CASE(reject_oversized_malicious_frame_immediately) {
    // Construct a 24-byte header claiming a 100 MB payload, without sending payload.
    auto hdr = FrameCodec::encode(FrameType::kPublish, kFlagNone, 7, nullptr, 0);
    // Patch payload_len [16..20) to 100 * 1024 * 1024
    const uint32_t huge = 100U * 1024U * 1024U;
    hdr[16] = static_cast<uint8_t>(huge & 0xFFU);
    hdr[17] = static_cast<uint8_t>((huge >> 8U) & 0xFFU);
    hdr[18] = static_cast<uint8_t>((huge >> 16U) & 0xFFU);
    hdr[19] = static_cast<uint8_t>((huge >> 24U) & 0xFFU);

    ByteBuffer buf;
    ASSERT_TRUE(buf.append(hdr.data(), hdr.size()));

    FrameDecoder decoder(1024 * 1024);  // 1 MB limit
    Frame out;
    Status err;
    EXPECT_EQ(decoder.decode(buf, out, err), DecodeResult::kError);
    EXPECT_EQ(err.code(), ErrorCode::kFrameTooLarge);
}

TEST_CASE(reject_crc_mismatch) {
    auto f = FrameCodec::encode(FrameType::kPublish, kFlagNone, 5, "payload", 7);
    f.back() ^= 0x01;  // flip last byte of payload
    ByteBuffer buf;
    ASSERT_TRUE(buf.append(f.data(), f.size()));
    Frame out;
    Status err;
    EXPECT_EQ(FrameDecoder().decode(buf, out, err), DecodeResult::kError);
    EXPECT_EQ(err.code(), ErrorCode::kCrcMismatch);
}

int main() {
    return ::edge_ipc_test::run_all_tests();
}
