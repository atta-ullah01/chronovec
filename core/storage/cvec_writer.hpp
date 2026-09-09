#pragma once

#include "core/storage/cvec_format.hpp"
#include "core/types.hpp"
#include "core/vector.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

namespace chronovec {

class CvecWriter {
public:
    CvecWriter(std::filesystem::path path, TableSchema schema,
               uint32_t row_group_size = DEFAULT_ROW_GROUP_SIZE);
    ~CvecWriter();

    CvecWriter(const CvecWriter&) = delete;
    CvecWriter& operator=(const CvecWriter&) = delete;

    void append_batch(const VectorBatch& batch);
    void flush_row_group();
    SegmentStats finalize();

private:
    struct ColumnBuffer {
        ColumnType type = ColumnType::INT64;
        std::vector<uint8_t> valid_bits;  // packed bitset: 1 bit per row
        std::vector<int64_t> i64_vals;
        std::vector<double> f64_vals;
        std::vector<uint8_t> bool_vals;
        StringArena str_vals;
        ZoneMap zonemap;

        explicit ColumnBuffer(ColumnType t) : type(t) { reset(); }

        void reset() {
            valid_bits.clear();
            i64_vals.clear();
            f64_vals.clear();
            bool_vals.clear();
            str_vals.clear();
            zonemap.reset(type);
        }
    };

    void append_row_from_batch(const VectorBatch& batch, uint16_t src_row);
    void set_valid_bit(std::vector<uint8_t>& bits, uint32_t row_idx, bool is_valid);
    bool get_valid_bit(const std::vector<uint8_t>& bits, uint32_t row_idx) const noexcept;

    std::filesystem::path final_path_;
    std::filesystem::path temp_path_;
    TableSchema schema_;
    uint32_t row_group_size_;
    std::ofstream out_;
    bool finalized_ = false;

    uint32_t buffered_rows_ = 0;
    std::vector<ColumnBuffer> buffers_;
    std::vector<RowGroupMeta> row_groups_;
    SegmentStats stats_;
};

}  // namespace chronovec
