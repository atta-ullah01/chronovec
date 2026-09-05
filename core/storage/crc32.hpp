#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

namespace chronovec {

namespace detail {
constexpr std::array<uint32_t, 256> make_crc32_table() noexcept {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1U) ? (0xEDB88320U ^ (c >> 1)) : (c >> 1);
        }
        table[i] = c;
    }
    return table;
}

inline constexpr auto CRC32_TABLE = make_crc32_table();
}  // namespace detail

inline uint32_t crc32_update(uint32_t crc, const uint8_t* data, size_t len) noexcept {
    uint32_t c = crc ^ 0xFFFFFFFFU;
    for (size_t i = 0; i < len; ++i) {
        c = detail::CRC32_TABLE[(c ^ data[i]) & 0xFFU] ^ (c >> 8);
    }
    return c ^ 0xFFFFFFFFU;
}

inline uint32_t crc32(const uint8_t* data, size_t len) noexcept {
    return crc32_update(0, data, len);
}

inline uint32_t crc32(const void* data, size_t len) noexcept {
    return crc32(static_cast<const uint8_t*>(data), len);
}

}  // namespace chronovec
