#pragma once

#include "exec/planner/ast.hpp"

#include <string_view>

namespace chronovec {

class SqlAdapter {
public:
    static SelectQuery parse(std::string_view sql);
};

}  // namespace chronovec
