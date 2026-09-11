#pragma once

#include "core/types.hpp"
#include "core/vector.hpp"
#include "exec/planner/ast.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace chronovec {

struct ExplainMetrics {
    uint64_t rows_scanned = 0;
    uint64_t row_groups_total = 0;
    uint64_t row_groups_pruned = 0;
    uint64_t zonemap_chunks_skipped = 0;
    uint64_t rows_returned = 0;
    double elapsed_ms = 0.0;
    std::string plan_summary;
};

struct MaterializedTable {
    TableSchema schema;
    std::vector<VectorBatch> batches;

    uint64_t total_rows() const noexcept {
        uint64_t n = 0;
        for (const auto& b : batches) n += b.sel.count;
        return n;
    }
};

// Compacts a VectorBatch with a non-identity SelectionVector into a dense batch (0..count-1).
inline VectorBatch compact_batch(const VectorBatch& in, const TableSchema& schema) {
    VectorBatch out(schema);
    uint16_t n = in.sel.count;
    out.raw_count = n;
    out.sel.set_identity(n);
    if (n == 0) return out;

    for (size_t c = 0; c < schema.columns.size(); ++c) {
        const auto& src = in.columns[c];
        auto& dst = out.columns[c];
        dst.type = src.type;
        if (src.validity.all_valid) {
            dst.validity.reset_all_valid();
        } else {
            dst.validity.all_valid = false;
            dst.validity.words.fill(0);
        }

        for (uint16_t i = 0; i < n; ++i) {
            uint16_t r = in.sel.row_at(i);
            if (!src.validity.is_valid(r)) {
                dst.validity.set_null(i);
                if (dst.type == ColumnType::STRING) dst.str_data.append("");
                continue;
            }
            if (!dst.validity.all_valid) dst.validity.set_valid(i);
            switch (dst.type) {
                case ColumnType::INT64:
                case ColumnType::TIMESTAMP_NS:
                    dst.i64_data[i] = src.get_i64(r);
                    break;
                case ColumnType::FLOAT64:
                    dst.f64_data[i] = src.f64_data[r];
                    break;
                case ColumnType::BOOL:
                    dst.bool_data[i] = src.bool_data[r];
                    break;
                case ColumnType::STRING:
                    dst.str_data.append(src.get_string(r));
                    break;
            }
        }
    }
    return out;
}

// Appends active rows of `src` into `batches` in chunks of up to VECTOR_SIZE.
inline void append_to_materialized(const VectorBatch& src, MaterializedTable& dst) {
    uint16_t active = src.sel.count;
    if (active == 0) return;
    if (dst.batches.empty() || dst.batches.back().raw_count == VECTOR_SIZE) {
        dst.batches.emplace_back(dst.schema);
    }

    uint16_t pos = 0;
    while (pos < active) {
        auto& out = dst.batches.back();
        if (out.raw_count == VECTOR_SIZE) {
            dst.batches.emplace_back(dst.schema);
            continue;
        }
        uint16_t space = static_cast<uint16_t>(VECTOR_SIZE - out.raw_count);
        uint16_t take = std::min<uint16_t>(space, active - pos);
        uint16_t base = out.raw_count;

        for (size_t c = 0; c < dst.schema.columns.size(); ++c) {
            const auto& scol = src.columns[c];
            auto& dcol = out.columns[c];
            for (uint16_t i = 0; i < take; ++i) {
                uint16_t sr = src.sel.row_at(pos + i);
                uint16_t dr = base + i;
                if (!scol.validity.is_valid(sr)) {
                    dcol.validity.set_null(dr);
                    if (dcol.type == ColumnType::STRING) dcol.str_data.append("");
                    continue;
                }
                if (!dcol.validity.all_valid) dcol.validity.set_valid(dr);
                switch (dcol.type) {
                    case ColumnType::INT64:
                    case ColumnType::TIMESTAMP_NS:
                        dcol.i64_data[dr] = scol.get_i64(sr);
                        break;
                    case ColumnType::FLOAT64:
                        dcol.f64_data[dr] = scol.f64_data[sr];
                        break;
                    case ColumnType::BOOL:
                        dcol.bool_data[dr] = scol.bool_data[sr];
                        break;
                    case ColumnType::STRING:
                        dcol.str_data.append(scol.get_string(sr));
                        break;
                }
            }
        }
        out.raw_count = static_cast<uint16_t>(base + take);
        out.sel.set_identity(out.raw_count);
        pos += take;
    }
}

}  // namespace chronovec
