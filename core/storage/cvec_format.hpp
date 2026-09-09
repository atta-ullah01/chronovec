#pragma once

#include "core/storage/zonemap.hpp"
#include "core/types.hpp"

#include <array>
#include <cstdint>
#include <cstring>
#include <vector>

namespace chronovec {

inline constexpr std::array<char, 8> CVEC_MAGIC = {'C', 'V', 'E', 'C', '0', '0', '0', '1'};
inline constexpr uint32_t CVEC_FORMAT_VERSION = 1;
inline constexpr size_t CVEC_FILE_HEADER_SIZE = 32;

inline constexpr uint8_t CHUNK_FLAG_IS_SORTED = 1 << 0;
inline constexpr uint8_t CHUNK_FLAG_HAS_NULLS = 1 << 1;
inline constexpr uint8_t CHUNK_FLAG_HAS_NAN_OR_NUL = 1 << 2;

// 32-byte segment header.
#pragma pack(push, 1)
struct CvecFileHeader {
    char magic[8];
    uint32_t version;
    uint32_t row_group_size;
    uint32_t num_row_groups;
    uint64_t footer_offset;
    uint32_t header_crc32;
};

struct CvecChunkHeader {
    uint16_t col_id;
    uint8_t type_tag;
    uint8_t codec_id;
    uint8_t flags;
    uint32_t row_count;
    uint32_t null_count;
    uint64_t min_val_bits;
    uint64_t max_val_bits;
    uint64_t raw_bytes;
    uint64_t compressed_bytes;
    uint32_t payload_crc32;
};
#pragma pack(pop)

static_assert(sizeof(CvecFileHeader) == CVEC_FILE_HEADER_SIZE, "CvecFileHeader must be 32 bytes");

struct ColumnChunkMeta {
    CvecChunkHeader header{};
    uint64_t chunk_file_offset = 0;  // offset of CvecChunkHeader in file
    uint64_t payload_file_offset = 0;
    uint64_t validity_bytes = 0;
    ZoneMap zonemap;
};

struct RowGroupMeta {
    uint32_t row_group_idx = 0;
    uint32_t row_count = 0;
    std::vector<ColumnChunkMeta> chunks;
};

struct SegmentStats {
    std::string path;
    uint64_t total_rows = 0;
    uint32_t num_row_groups = 0;
    uint64_t raw_bytes = 0;
    uint64_t compressed_bytes = 0;
    std::vector<CodecId> last_codecs;
};

}  // namespace chronovec
