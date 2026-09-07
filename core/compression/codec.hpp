#pragma once

#include "core/compression/delta_bitpack.hpp"
#include "core/compression/dict.hpp"
#include "core/compression/plain.hpp"
#include "core/compression/rle.hpp"
#include "core/types.hpp"
#include "core/vector.hpp"

#include <cstdint>
#include <unordered_set>
#include <vector>

namespace chronovec::compression {

// Heuristic codec selection per RowGroup:
// - RLE when avg_run_len >= 4.0
// - DELTA_BITPACK for TIMESTAMP_NS or monotonic INT64
// - DICT for STRING or low-cardinality INT64 (unique <= 0.25 * row_count, <= 65536 keys)
// - PLAIN otherwise
template <typename T>
inline CodecId select_numeric_codec(ColumnType type, const T* values, uint32_t row_count,
                                    bool is_sorted) {
    if (row_count == 0) return CodecId::PLAIN;

    uint32_t runs = 1;
    for (uint32_t i = 1; i < row_count; ++i) {
        if (values[i] != values[i - 1]) ++runs;
    }
    double avg_run_len = static_cast<double>(row_count) / static_cast<double>(runs);

    if (avg_run_len >= 4.0) {
        return CodecId::RLE;
    }

    if constexpr (std::is_same_v<T, int64_t>) {
        if (type == ColumnType::TIMESTAMP_NS || is_sorted) {
            return CodecId::DELTA_BITPACK;
        }
        // Check low cardinality for DICT (unique <= 0.25 * row_count, capped at 65536).
        uint32_t cap = std::min<uint32_t>(MAX_DICT_KEYS, row_count / 4);
        if (cap >= 1 && row_count >= 16) {
            std::unordered_set<int64_t> seen;
            seen.reserve(std::min<uint32_t>(cap + 1, 4096));
            bool fits = true;
            for (uint32_t i = 0; i < row_count; ++i) {
                seen.insert(values[i]);
                if (seen.size() > cap) {
                    fits = false;
                    break;
                }
            }
            if (fits) return CodecId::DICT;
        }
        // Check if values are closely clustered (small delta bit-width vs 64 bits).
        uint64_t total_bw = 0;
        uint32_t sample = std::min<uint32_t>(row_count, 256);
        for (uint32_t i = 1; i < sample; ++i) {
            int64_t d = static_cast<int64_t>(
                static_cast<uint64_t>(values[i]) - static_cast<uint64_t>(values[i - 1]));
            total_bw += bit_width64(zigzag_encode64(d));
        }
        if (sample > 16 && (total_bw / (sample - 1)) <= 32) {
            return CodecId::DELTA_BITPACK;
        }
    }

    return CodecId::PLAIN;
}

inline CodecId select_string_codec(const StringArena& arena, uint32_t row_count) {
    if (row_count == 0) return CodecId::PLAIN;

    uint32_t runs = 1;
    std::string_view prev = arena.get(0);
    for (uint32_t i = 1; i < row_count; ++i) {
        std::string_view cur = arena.get(i);
        if (cur != prev) {
            ++runs;
            prev = cur;
        }
    }
    double avg_run_len = static_cast<double>(row_count) / static_cast<double>(runs);
    if (avg_run_len >= 4.0) {
        return CodecId::RLE;
    }

    struct SvHash {
        size_t operator()(std::string_view sv) const noexcept {
            return std::hash<std::string_view>{}(sv);
        }
    };
    uint32_t cap = std::min<uint32_t>(MAX_DICT_KEYS, std::max<uint32_t>(1, row_count / 2));
    std::unordered_set<std::string_view, SvHash> seen;
    seen.reserve(std::min<uint32_t>(cap + 1, 4096));
    for (uint32_t i = 0; i < row_count; ++i) {
        seen.insert(arena.get(i));
        if (seen.size() > cap) {
            return CodecId::PLAIN;
        }
    }
    return CodecId::DICT;
}

}  // namespace chronovec::compression
