#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace edge_ipc {

struct TopicStats {
    uint64_t messages_published{0};
    uint64_t messages_dropped{0};
    size_t subscriber_count{0};
};

/// Segment-based topic router supporting exact topics, single-level ('+' / '*'),
/// and multi-level ('#' / trailing '/*') wildcards over '/' delimiters.
class TopicRouter {
public:
    static bool match(const std::string& pattern, const std::string& topic);

    void subscribe(uint64_t peer_id, const std::string& pattern);
    void unsubscribe(uint64_t peer_id, const std::string& pattern);
    void remove_peer(uint64_t peer_id);

    /// Returns unique matching peer IDs for `topic` and records a publish hit.
    std::vector<uint64_t> match_subscribers(const std::string& topic);

    void record_drop(const std::string& topic, uint64_t count = 1);

    std::unordered_map<std::string, TopicStats> snapshot() const;

private:
    std::unordered_map<std::string, std::unordered_set<uint64_t>> pattern_subs_;
    std::unordered_map<uint64_t, std::unordered_set<std::string>> peer_patterns_;
    std::unordered_map<std::string, uint64_t> topic_published_;
    std::unordered_map<std::string, uint64_t> topic_dropped_;
};

}  // namespace edge_ipc
