#pragma once

#include "core/storage/catalog.hpp"
#include "core/storage/cvec_reader.hpp"
#include "core/types.hpp"
#include "core/vector.hpp"
#include "exec/operators/operator.hpp"
#include "exec/planner/ast.hpp"
#include "exec/scheduler/morsel_pool.hpp"

#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <vector>

namespace chronovec {

struct ScanStats {
    std::atomic<uint64_t> rows_scanned{0};
    std::atomic<uint64_t> row_groups_total{0};
    std::atomic<uint64_t> row_groups_pruned{0};
    std::atomic<uint64_t> zonemap_chunks_skipped{0};
};

class TableScanOperator {
public:
    TableScanOperator(std::filesystem::path db_dir, TableMetadata table,
                      std::vector<uint16_t> projected_cols, ExprPtr zonemap_filter = nullptr);

    const TableSchema& output_schema() const noexcept { return out_schema_; }
    size_t total_morsels() const noexcept { return morsels_.size(); }

    // Evaluates whether a RowGroup can be skipped completely using ZoneMaps.
    static bool can_prune_row_group(const RowGroupMeta& rg, const ExprPtr& filter,
                                    uint64_t& chunks_skipped_out);

    // Executes scan for a single RowGroup morsel, invoking `emit(VectorBatch&)` per 2048-row batch.
    template <typename EmitFn>
    void scan_morsel(size_t morsel_idx, EmitFn&& emit) const {
        const auto& m = morsels_[morsel_idx];
        const auto& reader = readers_[m.segment_idx];
        const auto& rg = reader->row_group(m.row_group_idx);

        stats_.row_groups_total.fetch_add(1, std::memory_order_relaxed);
        uint64_t skipped_chunks = 0;
        if (zonemap_filter_ && can_prune_row_group(rg, zonemap_filter_, skipped_chunks)) {
            stats_.row_groups_pruned.fetch_add(1, std::memory_order_relaxed);
            stats_.zonemap_chunks_skipped.fetch_add(
                std::max<uint64_t>(skipped_chunks, projected_cols_.size()),
                std::memory_order_relaxed);
            return;
        }

        // Projection pushdown: read ONLY projected columns for this RowGroup.
        std::vector<CvecReader::DecodedColumn> decoded;
        decoded.reserve(projected_cols_.size());
        for (uint16_t col_idx : projected_cols_) {
            decoded.push_back(reader->read_column_chunk(m.row_group_idx, col_idx));
        }

        VectorBatch batch(out_schema_);
        uint32_t rg_rows = rg.row_count;
        uint32_t offset = 0;
        while (offset < rg_rows) {
            uint16_t take = static_cast<uint16_t>(std::min<uint32_t>(VECTOR_SIZE, rg_rows - offset));
            batch.reset(take);
            batch.raw_count = take;
            batch.sel.set_identity(take);

            for (size_t c = 0; c < projected_cols_.size(); ++c) {
                CvecReader::slice_into_vector(decoded[c], offset, take, batch.columns[c]);
            }
            stats_.rows_scanned.fetch_add(take, std::memory_order_relaxed);
            emit(batch);
            offset += take;
        }
    }

    template <typename EmitFn>
    void scan_parallel(MorselPool& pool, EmitFn&& emit) const {
        pool.parallel_for(morsels_.size(), [&](size_t worker_id, size_t morsel_idx) {
            scan_morsel(morsel_idx, [&](VectorBatch& batch) { emit(worker_id, batch); });
        });
    }

    void collect_metrics(ExplainMetrics& out) const noexcept {
        out.rows_scanned += stats_.rows_scanned.load(std::memory_order_relaxed);
        out.row_groups_total += stats_.row_groups_total.load(std::memory_order_relaxed);
        out.row_groups_pruned += stats_.row_groups_pruned.load(std::memory_order_relaxed);
        out.zonemap_chunks_skipped += stats_.zonemap_chunks_skipped.load(std::memory_order_relaxed);
    }

    bool is_column_sorted(uint16_t table_col_idx) const noexcept;

private:
    struct MorselRef {
        size_t segment_idx = 0;
        uint32_t row_group_idx = 0;
    };

    TableMetadata table_;
    std::vector<uint16_t> projected_cols_;
    TableSchema out_schema_;
    ExprPtr zonemap_filter_;
    std::vector<std::unique_ptr<CvecReader>> readers_;
    std::vector<MorselRef> morsels_;
    mutable ScanStats stats_;
};

}  // namespace chronovec
