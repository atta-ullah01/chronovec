#pragma once

#include "exec/operators/operator.hpp"
#include "exec/planner/ast.hpp"

#include <cstdint>
#include <vector>

namespace chronovec {

class TopNSortOperator {
public:
    struct SortKey {
        uint16_t col_idx = 0;
        bool desc = false;
    };

    // Sorts `input` by `keys` (NULLS LAST) and keeps at most `limit` rows (or all if limit < 0).
    static MaterializedTable execute(const MaterializedTable& input,
                                     const std::vector<SortKey>& keys,
                                     int64_t limit);
};

}  // namespace chronovec
