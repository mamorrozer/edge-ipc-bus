#pragma once

#include <cstdint>
#include <string>
#include <utility>

namespace edge_ipc {

enum class ErrorCode : uint16_t {
    kOk = 0,
    kInvalidArgument = 1,
    kSysError = 2,
    kWouldBlock = 3,
    kEof = 4,
    kProtocolError = 5,
    kCrcMismatch = 6,
    kFrameTooLarge = 7,
    kBufferFull = 8,
    kTimeout = 9,
    kNotFound = 10,
    kPeerDisconnected = 11,
    kPoolExhausted = 12,
    kLeaseExpired = 13,
    kAlreadyExists = 14,
    kInternalError = 15,
};

inline const char* error_code_name(ErrorCode code) noexcept {
    switch (code) {
        case ErrorCode::kOk: return "OK";
        case ErrorCode::kInvalidArgument: return "INVALID_ARGUMENT";
        case ErrorCode::kSysError: return "SYS_ERROR";
        case ErrorCode::kWouldBlock: return "WOULD_BLOCK";
        case ErrorCode::kEof: return "EOF";
        case ErrorCode::kProtocolError: return "PROTOCOL_ERROR";
        case ErrorCode::kCrcMismatch: return "CRC_MISMATCH";
        case ErrorCode::kFrameTooLarge: return "FRAME_TOO_LARGE";
        case ErrorCode::kBufferFull: return "BUFFER_FULL";
        case ErrorCode::kTimeout: return "TIMEOUT";
        case ErrorCode::kNotFound: return "NOT_FOUND";
        case ErrorCode::kPeerDisconnected: return "PEER_DISCONNECTED";
        case ErrorCode::kPoolExhausted: return "POOL_EXHAUSTED";
        case ErrorCode::kLeaseExpired: return "LEASE_EXPIRED";
        case ErrorCode::kAlreadyExists: return "ALREADY_EXISTS";
        case ErrorCode::kInternalError: return "INTERNAL_ERROR";
    }
    return "UNKNOWN";
}

class Status {
public:
    Status() noexcept = default;
    Status(ErrorCode code, std::string msg = {})
        : code_(code), message_(std::move(msg)) {}

    static Status ok() noexcept { return Status{}; }
    static Status error(ErrorCode code, std::string msg = {}) {
        return Status(code, std::move(msg));
    }

    bool is_ok() const noexcept { return code_ == ErrorCode::kOk; }
    explicit operator bool() const noexcept { return is_ok(); }

    ErrorCode code() const noexcept { return code_; }
    const std::string& message() const noexcept { return message_; }

    std::string to_string() const {
        if (is_ok()) return "OK";
        if (message_.empty()) return error_code_name(code_);
        return std::string(error_code_name(code_)) + ": " + message_;
    }

private:
    ErrorCode code_{ErrorCode::kOk};
    std::string message_;
};

template <typename T>
class Result {
public:
    Result(T value) : status_(Status::ok()), value_(std::move(value)), has_value_(true) {}
    Result(Status status) : status_(std::move(status)), has_value_(false) {}

    bool is_ok() const noexcept { return has_value_ && status_.is_ok(); }
    explicit operator bool() const noexcept { return is_ok(); }

    const Status& status() const noexcept { return status_; }
    T& value() & { return value_; }
    const T& value() const& { return value_; }
    T&& value() && { return std::move(value_); }

private:
    Status status_;
    T value_{};
    bool has_value_{false};
};

}  // namespace edge_ipc
