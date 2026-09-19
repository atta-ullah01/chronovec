#pragma once

#include "core/types.hpp"
#include "core/vector.hpp"
#include "exec/operators/operator.hpp"
#include "exec/planner/ast.hpp"

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

namespace chronovec {

struct AggSpec {
    AggFunc func = AggFunc::COUNT_STAR;
    ExprPtr arg;            // nullptr for COUNT(*)
    std::string out_name;
    ColumnType arg_type = ColumnType::INT64;
    ColumnType out_type = ColumnType::INT64;
};

struct WelfordState {
    uint64_t count = 0;
    double mean = 0.0;
    double m2 = 0.0;

    void update(double x) noexcept {
        ++count;
        double delta = x - mean;
        mean += delta / static_cast<double>(count);
        double delta2 = x - mean;
        m2 += delta * delta2;
    }

    // Merge two partial variance accumulators (parallel Welford).
    void merge(const WelfordState& other) noexcept {
        if (other.count == 0) return;
        if (count == 0) {
            *this = other;
            return;
        }
        uint64_t new_count = count + other.count;
        double delta = other.mean - mean;
        double n_a = static_cast<double>(count);
        double n_b = static_cast<double>(other.count);
        mean += delta * (n_b / static_cast<double>(new_count));
        m2 += other.m2 + delta * delta * (n_a * n_b / static_cast<double>(new_count));
        count = new_count;
    }
};

struct AggSlotState {
    uint64_t count = 0;
    int64_t sum_i64 = 0;
    double sum_f64 = 0.0;
    bool has_val = false;
    Value min_val;
    Value max_val;
    WelfordState welford;
};

// Thread-local open-addressing hash table for Morsel-driven parallel aggregation.
class WorkerAggTable {
public:
    WorkerAggTable(std::vector<ExprPtr> group_exprs, std::vector<AggSpec> aggs,
                   std::vector<ColumnType> key_types);

    void consume(const VectorBatch& batch);
    void merge_from(const WorkerAggTable& other);
    MaterializedTable finalize(const TableSchema& out_schema) const;

private:
    struct GroupEntry {
        std::string key_bytes;
        std::vector<Value> key_vals;
        std::vector<AggSlotState> states;
    };

    static uint64_t hash_bytes(std::string_view sv) noexcept;
    static void encode_key(const std::vector<ColumnVector>& key_cols, uint16_t row,
                           std::string& out_bytes);
    uint32_t find_or_insert(std::string_view key_bytes, uint64_t h,
                            const std::vector<ColumnVector>* key_cols, uint16_t row,
                            const std::vector<Value>* prebuilt_keys);
    void rehash(size_t new_cap);
    void update_agg_state(size_t agg_idx, AggSlotState& st, const ColumnVector& col,
                          uint16_t row) const;
    static void merge_agg_state(const AggSpec& spec, AggSlotState& dst, const AggSlotState& src);

    std::vector<ExprPtr> group_exprs_;
    std::vector<AggSpec> aggs_;
    std::vector<ColumnType> key_types_;

    std::vector<uint32_t> buckets_;  // open-addressing indices into entries_
    std::vector<GroupEntry> entries_;
    std::vector<ColumnVector> scratch_key_cols_;
    std::vector<ColumnVector> scratch_arg_cols_;
    std::string scratch_key_;
};

class MorselHashAggregate {
public:
    static TableSchema infer_schema(const std::vector<ExprPtr>& group_exprs,
                                    const std::vector<std::string>& group_names,
                                    const std::vector<AggSpec>& aggs,
                                    const TableSchema& input_schema);

    static MaterializedTable merge_workers(std::vector<WorkerAggTable>& workers,
                                           const TableSchema& out_schema,
                                           bool is_global_agg,
                                           const std::vector<AggSpec>& aggs);
};

}  // namespace chronovec
