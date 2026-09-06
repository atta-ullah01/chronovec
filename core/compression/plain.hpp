#pragma once

#include "core/types.hpp"
#include "core/vector.hpp"

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace chronovec::compression {

template <typename T>
inline void append_pod(std::vector<uint8_t>& out, T val) {
    const uint8_t* p = reinterpret_cast<const uint8_t*>(&val);
    out.insert(out.end(), p, p + sizeof(T));
}

template <typename T>
inline T read_pod(const uint8_t* data, size_t size, size_t& offset) {
    if (offset + sizeof(T) > size) {
        throw std::runtime_error("Corrupt compressed buffer: unexpected EOF");
    }
    T val{};
    std::memcpy(&val, data + offset, sizeof(T));
    offset += sizeof(T);
    return val;
}

inline void encode_plain_fixed(const void* src, uint32_t row_count, size_t elem_size,
                               std::vector<uint8_t>& out) {
    size_t bytes = static_cast<size_t>(row_count) * elem_size;
    size_t prev = out.size();
    out.resize(prev + bytes);
    if (bytes > 0) {
        std::memcpy(out.data() + prev, src, bytes);
    }
}

inline void decode_plain_fixed(const uint8_t* src, size_t src_bytes, uint32_t row_count,
                               size_t elem_size, void* dst) {
    size_t expected = static_cast<size_t>(row_count) * elem_size;
    if (src_bytes < expected) {
        throw std::runtime_error("PLAIN fixed decode truncated");
    }
    if (expected > 0) {
        std::memcpy(dst, src, expected);
    }
}

// String PLAIN format: [u32 row_count][u32 offsets[row_count + 1]][raw utf8 bytes]
inline void encode_plain_strings(const StringArena& arena, uint32_t row_count,
                                 std::vector<uint8_t>& out) {
    append_pod<uint32_t>(out, row_count);
    if (row_count == 0) return;
    if (arena.offsets.size() < static_cast<size_t>(row_count) + 1) {
        throw std::runtime_error("StringArena offsets underflow");
    }
    uint32_t base = arena.offsets[0];
    for (uint32_t i = 0; i <= row_count; ++i) {
        append_pod<uint32_t>(out, arena.offsets[i] - base);
    }
    uint32_t total_bytes = arena.offsets[row_count] - base;
    if (total_bytes > 0) {
        out.insert(out.end(), arena.data.data() + base, arena.data.data() + base + total_bytes);
    }
}

inline void decode_plain_strings(const uint8_t* src, size_t src_bytes, uint32_t expected_rows,
                                 StringArena& arena) {
    size_t off = 0;
    uint32_t n = read_pod<uint32_t>(src, src_bytes, off);
    if (n != expected_rows) {
        throw std::runtime_error("PLAIN string row count mismatch");
    }
    arena.clear();
    if (n == 0) return;
    size_t offsets_bytes = static_cast<size_t>(n + 1) * sizeof(uint32_t);
    if (off + offsets_bytes > src_bytes) {
        throw std::runtime_error("PLAIN string offsets truncated");
    }
    arena.offsets.resize(n + 1);
    std::memcpy(arena.offsets.data(), src + off, offsets_bytes);
    off += offsets_bytes;

    uint32_t data_bytes = arena.offsets[n];
    if (off + data_bytes > src_bytes) {
        throw std::runtime_error("PLAIN string data truncated");
    }
    arena.data.resize(data_bytes);
    if (data_bytes > 0) {
        std::memcpy(arena.data.data(), src + off, data_bytes);
    }
}

}  // namespace chronovec::compression
