#pragma once

#include "core/vector.hpp"
#include "exec/planner/ast.hpp"

namespace chronovec {

class FilterOperator {
public:
    // Evaluates `predicate` against `batch`, filtering `batch.sel` in-place (zero data copy).
    static void apply(const ExprPtr& predicate, VectorBatch& batch);

    // Evaluates any scalar or boolean expression into `out` across active rows in `batch`.
    static void eval_expr(const ExprPtr& expr, const VectorBatch& batch, ColumnVector& out);
};

}  // namespace chronovec
