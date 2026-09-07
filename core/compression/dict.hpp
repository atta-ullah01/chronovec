#pragma once

#include "core/compression/delta_bitpack.hpp"
#include "core/compression/plain.hpp"
#include "core/vector.hpp"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace chronovec::compression {

inline constexpr uint32_t MAX_DICT_KEYS = 65536;

// String Dictionary Format:
// [u32 row_count][u32 dict_size][StringArena plain dict entries][u8 bit_width][bitpacked u64 codes]
inline void encode_dict_strings(const StringArena& arena, uint32_t row_count,
                                std::vector<uint8_t>& out) {
    append_pod<uint32_t>(out, row_count);
    if (row_count == 0) {
        append_pod<uint32_t>(out, 0);
        return;
    }

    struct SvHash {
        using is_transparent = void;
        size_t operator()(std::string_view sv) const noexcept {
            return std::hash<std::string_view>{}(sv);
        }
    };

    std::unordered_map<std::string_view, uint32_t, SvHash, std::equal_to<>> dict_map;
    dict_map.reserve(std::min<uint32_t>(row_count, 4096));
    StringArena dict_arena;
    std::vector<uint64_t> codes(row_count);

    for (uint32_t i = 0; i < row_count; ++i) {
        std::string_view sv = arena.get(i);
        auto it = dict_map.find(sv);
        if (it == dict_map.end()) {
            uint32_t code = static_cast<uint32_t>(dict_arena.row_count());
            if (code >= MAX_DICT_KEYS) {
                throw std::runtime_error("Dictionary capacity exceeded 65536 keys");
            }
            dict_arena.append(sv);
            // sv points into the immutable input arena.
            dict_map.emplace(sv, code);
            codes[i] = code;
        } else {
            codes[i] = it->second;
        }
    }

    uint32_t dict_size = static_cast<uint32_t>(dict_arena.row_count());
    append_pod<uint32_t>(out, dict_size);
    encode_plain_strings(dict_arena, dict_size, out);

    uint8_t bw = dict_size <= 1 ? 0 : bit_width64(dict_size - 1);
    out.push_back(bw);
    bitpack_u64(codes.data(), row_count, bw, out);
}

inline void decode_dict_strings_meta(const uint8_t* src, size_t src_bytes,
                                     uint32_t expected_rows,
                                     std::vector<std::string>& dict_out,
                                     std::vector<uint32_t>& codes_out) {
    size_t off = 0;
    uint32_t n = read_pod<uint32_t>(src, src_bytes, off);
    if (n != expected_rows) {
        throw std::runtime_error("DICT string row count mismatch");
    }
    uint32_t dict_size = read_pod<uint32_t>(src, src_bytes, off);
    dict_out.clear();
    codes_out.assign(n, 0);
    if (n == 0) return;

    StringArena dict_arena;
    decode_plain_strings(src + off, src_bytes - off, dict_size, dict_arena);
    // Advance `off` past encoded plain string arena: 4 + (dict_size+1)*4 + data_bytes
    off += sizeof(uint32_t);
    if (dict_size > 0) {
        off += static_cast<size_t>(dict_size + 1) * sizeof(uint32_t);
        off += dict_arena.data.size();
    }

    dict_out.reserve(dict_size);
    for (uint32_t i = 0; i < dict_size; ++i) {
        dict_out.emplace_back(dict_arena.get(i));
    }

    uint8_t bw = read_pod<uint8_t>(src, src_bytes, off);
    std::vector<uint64_t> tmp_codes(n);
    bitunpack_u64(src, src_bytes, off, n, bw, tmp_codes.data());
    for (uint32_t i = 0; i < n; ++i) {
        if (tmp_codes[i] >= dict_size) {
            throw std::runtime_error("DICT string code out of range");
        }
        codes_out[i] = static_cast<uint32_t>(tmp_codes[i]);
    }
}

// INT64 Dictionary Format:
// [u32 row_count][u32 dict_size][i64 dict_entries[dict_size]][u8 bit_width][bitpacked u64 codes]
inline void encode_dict_i64(const int64_t* values, uint32_t row_count,
                            std::vector<uint8_t>& out) {
    append_pod<uint32_t>(out, row_count);
    if (row_count == 0) {
        append_pod<uint32_t>(out, 0);
        return;
    }

    std::unordered_map<int64_t, uint32_t> dict_map;
    dict_map.reserve(std::min<uint32_t>(row_count, 4096));
    std::vector<int64_t> dict_vals;
    std::vector<uint64_t> codes(row_count);

    for (uint32_t i = 0; i < row_count; ++i) {
        int64_t v = values[i];
        auto [it, inserted] = dict_map.emplace(v, static_cast<uint32_t>(dict_vals.size()));
        if (inserted) {
            if (dict_vals.size() >= MAX_DICT_KEYS) {
                throw std::runtime_error("INT64 dictionary exceeded 65536 keys");
            }
            dict_vals.push_back(v);
        }
        codes[i] = it->second;
    }

    uint32_t dict_size = static_cast<uint32_t>(dict_vals.size());
    append_pod<uint32_t>(out, dict_size);
    encode_plain_fixed(dict_vals.data(), dict_size, sizeof(int64_t), out);

    uint8_t bw = dict_size <= 1 ? 0 : bit_width64(dict_size - 1);
    out.push_back(bw);
    bitpack_u64(codes.data(), row_count, bw, out);
}

inline void decode_dict_i64_meta(const uint8_t* src, size_t src_bytes,
                                 uint32_t expected_rows,
                                 std::vector<int64_t>& dict_out,
                                 std::vector<uint32_t>& codes_out) {
    size_t off = 0;
    uint32_t n = read_pod<uint32_t>(src, src_bytes, off);
    if (n != expected_rows) {
        throw std::runtime_error("DICT i64 row count mismatch");
    }
    uint32_t dict_size = read_pod<uint32_t>(src, src_bytes, off);
    dict_out.resize(dict_size);
    codes_out.assign(n, 0);
    if (n == 0) return;

    decode_plain_fixed(src + off, src_bytes - off, dict_size, sizeof(int64_t), dict_out.data());
    off += static_cast<size_t>(dict_size) * sizeof(int64_t);

    uint8_t bw = read_pod<uint8_t>(src, src_bytes, off);
    std::vector<uint64_t> tmp_codes(n);
    bitunpack_u64(src, src_bytes, off, n, bw, tmp_codes.data());
    for (uint32_t i = 0; i < n; ++i) {
        if (tmp_codes[i] >= dict_size) {
            throw std::runtime_error("DICT i64 code out of range");
        }
        codes_out[i] = static_cast<uint32_t>(tmp_codes[i]);
    }
}

}  // namespace chronovec::compression
