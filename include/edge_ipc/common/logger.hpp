#pragma once

#include <atomic>
#include <cstdint>
#include <string>

namespace edge_ipc {

enum class LogLevel : uint8_t {
    kTrace = 0,
    kDebug = 1,
    kInfo = 2,
    kWarn = 3,
    kError = 4,
    kOff = 5,
};

class Logger {
public:
    static Logger& instance() noexcept;

    void set_level(LogLevel level) noexcept {
        level_.store(static_cast<uint8_t>(level), std::memory_order_relaxed);
    }

    LogLevel level() const noexcept {
        return static_cast<LogLevel>(level_.load(std::memory_order_relaxed));
    }

    bool enabled(LogLevel lvl) const noexcept {
        return static_cast<uint8_t>(lvl) >= level_.load(std::memory_order_relaxed);
    }

    void log(LogLevel lvl, const char* file, int line, const char* fmt, ...)
        __attribute__((format(printf, 5, 6)));

private:
    Logger() = default;
    std::atomic<uint8_t> level_{static_cast<uint8_t>(LogLevel::kInfo)};
};

LogLevel parse_log_level(const std::string& s) noexcept;

}  // namespace edge_ipc

#define EDGE_LOG(lvl, ...)                                                     \
    do {                                                                       \
        if (::edge_ipc::Logger::instance().enabled((lvl))) {                   \
            ::edge_ipc::Logger::instance().log((lvl), __FILE__, __LINE__,      \
                                               __VA_ARGS__);                   \
        }                                                                      \
    } while (0)

#define EDGE_LOG_TRACE(...) EDGE_LOG(::edge_ipc::LogLevel::kTrace, __VA_ARGS__)
#define EDGE_LOG_DEBUG(...) EDGE_LOG(::edge_ipc::LogLevel::kDebug, __VA_ARGS__)
#define EDGE_LOG_INFO(...) EDGE_LOG(::edge_ipc::LogLevel::kInfo, __VA_ARGS__)
#define EDGE_LOG_WARN(...) EDGE_LOG(::edge_ipc::LogLevel::kWarn, __VA_ARGS__)
#define EDGE_LOG_ERROR(...) EDGE_LOG(::edge_ipc::LogLevel::kError, __VA_ARGS__)
