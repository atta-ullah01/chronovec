#pragma once

#include "core/types.hpp"
#include "core/vector.hpp"
#include "exec/operators/operator.hpp"
#include "exec/planner/ast.hpp"

#include <vector>

namespace chronovec {

class ProjectOperator {
public:
    static TableSchema infer_schema(const std::vector<SelectItem>& items,
                                    const TableSchema& input_schema);

    static void apply_batch(const std::vector<SelectItem>& items, const VectorBatch& in,
                            const TableSchema& out_schema, VectorBatch& out);

    // Evaluates stateful window functions (EMA, ROLLING_STDDEV, Z_SCORE) across materialized batches.
    static MaterializedTable apply_windows(const std::vector<SelectItem>& items,
                                           const MaterializedTable& input);
};

}  // namespace chronovec
