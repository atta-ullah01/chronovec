#pragma once

#include "core/compression/plain.hpp"

#include <algorithm>
#include <bit>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace chronovec::compression {

inline uint64_t zigzag_encode64(int64_t v) noexcept {
    uint64_t u = static_cast<uint64_t>(v);
    return (u << 1) ^ static_cast<uint64_t>(v >> 63);
}

inline int64_t zigzag_decode64(uint64_t u) noexcept {
    return static_cast<int64_t>((u >> 1) ^ (~(u & 1ULL) + 1ULL));
}

inline uint8_t bit_width64(uint64_t v) noexcept {
    return v == 0 ? 0 : static_cast<uint8_t>(64 - std::countl_zero(v));
}

// Packs `count` values each masked to `bw` bits into little-endian uint64 words.
inline void bitpack_u64(const uint64_t* vals, uint32_t count, uint8_t bw,
                        std::vector<uint8_t>& out) {
    if (bw == 0 || count == 0) return;
    if (bw == 64) {
        size_t bytes = static_cast<size_t>(count) * 8;
        size_t prev = out.size();
        out.resize(prev + bytes);
        std::memcpy(out.data() + prev, vals, bytes);
        return;
    }
    size_t total_bits = static_cast<size_t>(count) * bw;
    size_t num_words = (total_bits + 63) / 64;
    std::vector<uint64_t> words(num_words, 0);

    size_t bit_pos = 0;
    uint64_t mask = (uint64_t{1} << bw) - 1ULL;
    for (uint32_t i = 0; i < count; ++i) {
        uint64_t v = vals[i] & mask;
        size_t word_idx = bit_pos >> 6;
        uint32_t bit_off = static_cast<uint32_t>(bit_pos & 63);
        words[word_idx] |= (v << bit_off);
        if (bit_off + bw > 64) {
            words[word_idx + 1] |= (v >> (64 - bit_off));
        }
        bit_pos += bw;
    }
    size_t bytes = num_words * sizeof(uint64_t);
    size_t prev = out.size();
    out.resize(prev + bytes);
    std::memcpy(out.data() + prev, words.data(), bytes);
}

inline void bitunpack_u64(const uint8_t* src, size_t src_bytes, size_t& off,
                          uint32_t count, uint8_t bw, uint64_t* dst) {
    if (count == 0) return;
    if (bw == 0) {
        std::fill_n(dst, count, 0ULL);
        return;
    }
    if (bw > 64) {
        throw std::runtime_error("Invalid bit width > 64");
    }
    if (bw == 64) {
        size_t bytes = static_cast<size_t>(count) * 8;
        if (off + bytes > src_bytes) throw std::runtime_error("Bitunpack64 truncated");
        std::memcpy(dst, src + off, bytes);
        off += bytes;
        return;
    }
    size_t total_bits = static_cast<size_t>(count) * bw;
    size_t num_words = (total_bits + 63) / 64;
    size_t bytes = num_words * sizeof(uint64_t);
    if (off + bytes > src_bytes) throw std::runtime_error("Bitunpack truncated");

    std::vector<uint64_t> words(num_words);
    std::memcpy(words.data(), src + off, bytes);
    off += bytes;

    uint64_t mask = (uint64_t{1} << bw) - 1ULL;
    size_t bit_pos = 0;
    for (uint32_t i = 0; i < count; ++i) {
        size_t word_idx = bit_pos >> 6;
        uint32_t bit_off = static_cast<uint32_t>(bit_pos & 63);
        uint64_t v = words[word_idx] >> bit_off;
        if (bit_off + bw > 64) {
            v |= words[word_idx + 1] << (64 - bit_off);
        }
        dst[i] = v & mask;
        bit_pos += bw;
    }
}

// DELTA_BITPACK:
// [u32 count][i64 first_val]
// For each 128-delta mini-block (covering remaining count - 1 values):
//   [u8 bit_width][bitpacked zigzag(v_i - v_{i-1})]
inline void encode_delta_bitpack(const int64_t* values, uint32_t row_count,
                                 std::vector<uint8_t>& out) {
    constexpr uint32_t MINI_BLOCK = 128;
    append_pod<uint32_t>(out, row_count);
    if (row_count == 0) return;

    append_pod<int64_t>(out, values[0]);
    if (row_count == 1) return;

    uint64_t deltas[MINI_BLOCK];
    uint32_t idx = 1;
    int64_t prev = values[0];
    while (idx < row_count) {
        uint32_t blk = std::min<uint32_t>(MINI_BLOCK, row_count - idx);
        uint8_t max_bw = 0;
        for (uint32_t j = 0; j < blk; ++j) {
            // Unsigned diff avoids signed overflow UB on arbitrary int64 extremes.
            int64_t diff = static_cast<int64_t>(
                static_cast<uint64_t>(values[idx + j]) - static_cast<uint64_t>(prev));
            uint64_t zz = zigzag_encode64(diff);
            deltas[j] = zz;
            max_bw = std::max(max_bw, bit_width64(zz));
            prev = values[idx + j];
        }
        out.push_back(max_bw);
        bitpack_u64(deltas, blk, max_bw, out);
        idx += blk;
    }
}

inline void decode_delta_bitpack(const uint8_t* src, size_t src_bytes,
                                 uint32_t expected_rows, int64_t* dst) {
    constexpr uint32_t MINI_BLOCK = 128;
    size_t off = 0;
    uint32_t count = read_pod<uint32_t>(src, src_bytes, off);
    if (count != expected_rows) {
        throw std::runtime_error("DELTA_BITPACK row count mismatch");
    }
    if (count == 0) return;

    int64_t prev = read_pod<int64_t>(src, src_bytes, off);
    dst[0] = prev;
    if (count == 1) return;

    uint64_t deltas[MINI_BLOCK];
    uint32_t idx = 1;
    while (idx < count) {
        uint32_t blk = std::min<uint32_t>(MINI_BLOCK, count - idx);
        uint8_t bw = read_pod<uint8_t>(src, src_bytes, off);
        bitunpack_u64(src, src_bytes, off, blk, bw, deltas);
        for (uint32_t j = 0; j < blk; ++j) {
            int64_t diff = zigzag_decode64(deltas[j]);
            prev = static_cast<int64_t>(static_cast<uint64_t>(prev) + static_cast<uint64_t>(diff));
            dst[idx + j] = prev;
        }
        idx += blk;
    }
}

}  // namespace chronovec::compression
