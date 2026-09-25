#pragma once

#include "core/storage/catalog.hpp"
#include "exec/operators/operator.hpp"
#include "exec/planner/ast.hpp"
#include "exec/scheduler/morsel_pool.hpp"

namespace chronovec {

class PhysicalPlanner {
public:
    static MaterializedTable execute(const Catalog& catalog,
                                     const SelectQuery& query,
                                     MorselPool& pool,
                                     ExplainMetrics& metrics);
};

}  // namespace chronovec
