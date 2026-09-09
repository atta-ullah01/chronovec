#pragma once

#include "core/storage/cvec_format.hpp"
#include "core/types.hpp"
#include "core/vector.hpp"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

namespace chronovec {

// Thread-safe (pread-based) reader for an immutable .cvec segment file.
class CvecReader {
public:
    explicit CvecReader(const std::filesystem::path& path);
    ~CvecReader();

    CvecReader(const CvecReader&) = delete;
    CvecReader& operator=(const CvecReader&) = delete;

    const TableSchema& schema() const noexcept { return schema_; }
    const CvecFileHeader& file_header() const noexcept { return header_; }
    uint32_t num_row_groups() const noexcept { return static_cast<uint32_t>(row_groups_.size()); }
    const RowGroupMeta& row_group(uint32_t idx) const { return row_groups_.at(idx); }
    uint64_t total_rows() const noexcept;
    const std::string& path() const noexcept { return path_; }

    // Decodes an entire RowGroup for the requested column indices (projection pushdown).
    // Note: returned ColumnVectors contain up to `rg.row_count` elements.
    struct DecodedColumn {
        ColumnType type = ColumnType::INT64;
        uint32_t row_count = 0;
        bool has_nulls = false;
        std::vector<uint64_t> valid_words;
        std::vector<int64_t> i64_data;
        std::vector<double> f64_data;
        std::vector<uint8_t> bool_data;
        StringArena str_data;

        bool is_dict_encoded = false;
        std::vector<uint32_t> dict_codes;
        std::shared_ptr<const std::vector<std::string>> dict_strings;
        std::shared_ptr<const std::vector<int64_t>> dict_i64;

        bool is_valid(uint32_t row) const noexcept {
            if (!has_nulls) return true;
            return (valid_words[row >> 6] >> (row & 63)) & 1ULL;
        }
    };

    DecodedColumn read_column_chunk(uint32_t rg_idx, uint16_t col_idx) const;

    // Slices rows [offset, offset + count) from a DecodedColumn into a 2048-row ColumnVector.
    static void slice_into_vector(const DecodedColumn& decoded, uint32_t offset, uint16_t count,
                                  ColumnVector& out);

private:
    void pread_exact(uint64_t offset, void* dst, size_t bytes) const;

    std::string path_;
    int fd_ = -1;
    uint64_t file_size_ = 0;
    CvecFileHeader header_{};
    TableSchema schema_;
    std::vector<RowGroupMeta> row_groups_;
};

}  // namespace chronovec
