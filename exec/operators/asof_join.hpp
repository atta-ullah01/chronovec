#pragma once

#include "core/types.hpp"
#include "exec/operators/operator.hpp"
#include "exec/planner/ast.hpp"
#include "exec/scheduler/morsel_pool.hpp"

#include <cstdint>
#include <utility>
#include <vector>

namespace chronovec {

class AsofJoinOperator {
public:
    // Executes ASOF JOIN / ASOF LEFT JOIN.
    // Partitioned by eq_keys, exploiting is_sorted metadata when already ordered by ts.
    static MaterializedTable execute(
        const MaterializedTable& left,
        const MaterializedTable& right,
        const std::vector<std::pair<uint16_t, uint16_t>>& eq_keys,
        uint16_t left_ts_col,
        uint16_t right_ts_col,
        CmpOp asof_op,
        int64_t within_ns,
        bool is_left_join,
        bool left_sorted_hint,
        bool right_sorted_hint,
        const TableSchema& out_schema,
        MorselPool& pool);
};

}  // namespace chronovec
