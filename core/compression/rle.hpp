#pragma once

#include "core/compression/plain.hpp"
#include "core/vector.hpp"

#include <cstdint>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace chronovec::compression {

// RLE format for fixed-width T: [u32 num_runs] followed by num_runs * { u32 run_len, T val }.
template <typename T>
inline void encode_rle_fixed(const T* values, uint32_t row_count, std::vector<uint8_t>& out) {
    size_t header_pos = out.size();
    append_pod<uint32_t>(out, 0);
    if (row_count == 0) return;

    uint32_t num_runs = 0;
    T cur = values[0];
    uint32_t run_len = 1;
    for (uint32_t i = 1; i < row_count; ++i) {
        if (values[i] == cur) {
            ++run_len;
        } else {
            append_pod<uint32_t>(out, run_len);
            append_pod<T>(out, cur);
            ++num_runs;
            cur = values[i];
            run_len = 1;
        }
    }
    append_pod<uint32_t>(out, run_len);
    append_pod<T>(out, cur);
    ++num_runs;
    std::memcpy(out.data() + header_pos, &num_runs, sizeof(num_runs));
}

template <typename T>
inline void decode_rle_fixed(const uint8_t* src, size_t src_bytes, uint32_t expected_rows, T* dst) {
    size_t off = 0;
    uint32_t num_runs = read_pod<uint32_t>(src, src_bytes, off);
    uint32_t written = 0;
    for (uint32_t r = 0; r < num_runs; ++r) {
        uint32_t run_len = read_pod<uint32_t>(src, src_bytes, off);
        T val = read_pod<T>(src, src_bytes, off);
        if (written + run_len > expected_rows) {
            throw std::runtime_error("RLE fixed decode exceeds expected row count");
        }
        for (uint32_t k = 0; k < run_len; ++k) {
            dst[written++] = val;
        }
    }
    if (written != expected_rows) {
        throw std::runtime_error("RLE fixed decode row count mismatch");
    }
}

// String RLE format: [u32 num_runs] followed by { u32 run_len, u32 str_len, bytes[str_len] }.
inline void encode_rle_strings(const StringArena& arena, uint32_t row_count,
                               std::vector<uint8_t>& out) {
    size_t header_pos = out.size();
    append_pod<uint32_t>(out, 0);
    if (row_count == 0) return;

    uint32_t num_runs = 0;
    std::string_view cur = arena.get(0);
    uint32_t run_len = 1;
    auto flush_run = [&](uint32_t len, std::string_view sv) {
        append_pod<uint32_t>(out, len);
        append_pod<uint32_t>(out, static_cast<uint32_t>(sv.size()));
        out.insert(out.end(), sv.begin(), sv.end());
        ++num_runs;
    };

    for (uint32_t i = 1; i < row_count; ++i) {
        std::string_view v = arena.get(i);
        if (v == cur) {
            ++run_len;
        } else {
            flush_run(run_len, cur);
            cur = v;
            run_len = 1;
        }
    }
    flush_run(run_len, cur);
    std::memcpy(out.data() + header_pos, &num_runs, sizeof(num_runs));
}

inline void decode_rle_strings(const uint8_t* src, size_t src_bytes, uint32_t expected_rows,
                               StringArena& arena) {
    size_t off = 0;
    uint32_t num_runs = read_pod<uint32_t>(src, src_bytes, off);
    arena.clear();
    arena.reserve(expected_rows, expected_rows * 4);
    uint32_t written = 0;
    for (uint32_t r = 0; r < num_runs; ++r) {
        uint32_t run_len = read_pod<uint32_t>(src, src_bytes, off);
        uint32_t slen = read_pod<uint32_t>(src, src_bytes, off);
        if (off + slen > src_bytes) {
            throw std::runtime_error("RLE string payload truncated");
        }
        std::string_view sv(reinterpret_cast<const char*>(src + off), slen);
        off += slen;
        if (written + run_len > expected_rows) {
            throw std::runtime_error("RLE string decode exceeds expected row count");
        }
        for (uint32_t k = 0; k < run_len; ++k) {
            arena.append(sv);
            ++written;
        }
    }
    if (written != expected_rows) {
        throw std::runtime_error("RLE string decode row count mismatch");
    }
}

}  // namespace chronovec::compression
