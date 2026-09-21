#pragma once

#include "core/types.hpp"
#include "exec/operators/operator.hpp"
#include "exec/scheduler/morsel_pool.hpp"

#include <cstdint>
#include <utility>
#include <vector>

namespace chronovec {

class GraceRadixHashJoin {
public:
    static constexpr size_t NUM_PARTITIONS = 64;  // 2^6 radix partitions

    static MaterializedTable execute(const MaterializedTable& left,
                                     const MaterializedTable& right,
                                     const std::vector<std::pair<uint16_t, uint16_t>>& key_pairs,
                                     bool is_left_join,
                                     const TableSchema& out_schema,
                                     MorselPool& pool);
};

}  // namespace chronovec
