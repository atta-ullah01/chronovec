#pragma once

#include "core/types.hpp"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace chronovec {

struct Expr;
using ExprPtr = std::shared_ptr<Expr>;

enum class ArithOp { ADD, SUB, MUL, DIV };
enum class CmpOp { EQ, NE, LT, LE, GT, GE };
enum class LogicOp { AND, OR };
enum class AggFunc { COUNT_STAR, COUNT, SUM, MIN, MAX, AVG, STDDEV };
enum class WindowFunc { EMA, ROLLING_STDDEV, Z_SCORE };

struct Expr {
    enum class Kind {
        COLUMN_REF,
        LITERAL,
        UNARY_NEG,
        NOT,
        IS_NULL,
        ARITH,
        CMP,
        BETWEEN,
        IN_LIST,
        LOGIC,
        TIME_BUCKET,
        AGG,
        WINDOW,
    };

    Kind kind = Kind::LITERAL;

    // COLUMN_REF
    std::string table_alias;
    std::string col_name;
    int32_t bound_col_idx = -1;
    ColumnType bound_type = ColumnType::INT64;

    // LITERAL
    Value literal;

    // UNARY_NEG / NOT / IS_NULL
    ExprPtr child;
    bool is_not_null = false;  // for IS_NULL -> IS NOT NULL

    // ARITH / CMP / LOGIC
    ExprPtr left;
    ExprPtr right;
    ArithOp arith_op = ArithOp::ADD;
    CmpOp cmp_op = CmpOp::EQ;
    LogicOp logic_op = LogicOp::AND;

    // BETWEEN
    ExprPtr low;
    ExprPtr high;

    // IN_LIST
    std::vector<Value> in_values;

    // TIME_BUCKET
    int64_t bucket_interval_ns = 0;

    // AGG
    AggFunc agg_func = AggFunc::COUNT_STAR;

    // WINDOW
    WindowFunc win_func = WindowFunc::EMA;
    double win_param = 10.0;  // period or alpha

    static ExprPtr make_col(std::string tbl, std::string col) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::COLUMN_REF;
        e->table_alias = std::move(tbl);
        e->col_name = std::move(col);
        return e;
    }

    static ExprPtr make_lit(Value v) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::LITERAL;
        e->literal = std::move(v);
        e->bound_type = e->literal.type;
        return e;
    }

    static ExprPtr make_arith(ArithOp op, ExprPtr l, ExprPtr r) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::ARITH;
        e->arith_op = op;
        e->left = std::move(l);
        e->right = std::move(r);
        return e;
    }

    static ExprPtr make_cmp(CmpOp op, ExprPtr l, ExprPtr r) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::CMP;
        e->cmp_op = op;
        e->left = std::move(l);
        e->right = std::move(r);
        e->bound_type = ColumnType::BOOL;
        return e;
    }

    static ExprPtr make_logic(LogicOp op, ExprPtr l, ExprPtr r) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::LOGIC;
        e->logic_op = op;
        e->left = std::move(l);
        e->right = std::move(r);
        e->bound_type = ColumnType::BOOL;
        return e;
    }

    static ExprPtr make_not(ExprPtr c) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::NOT;
        e->child = std::move(c);
        e->bound_type = ColumnType::BOOL;
        return e;
    }

    static ExprPtr make_neg(ExprPtr c) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::UNARY_NEG;
        e->child = std::move(c);
        return e;
    }

    static ExprPtr make_is_null(ExprPtr c, bool not_null) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::IS_NULL;
        e->child = std::move(c);
        e->is_not_null = not_null;
        e->bound_type = ColumnType::BOOL;
        return e;
    }

    static ExprPtr make_between(ExprPtr target, ExprPtr lo, ExprPtr hi) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::BETWEEN;
        e->child = std::move(target);
        e->low = std::move(lo);
        e->high = std::move(hi);
        e->bound_type = ColumnType::BOOL;
        return e;
    }

    static ExprPtr make_in(ExprPtr target, std::vector<Value> vals) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::IN_LIST;
        e->child = std::move(target);
        e->in_values = std::move(vals);
        e->bound_type = ColumnType::BOOL;
        return e;
    }

    static ExprPtr make_time_bucket(int64_t interval_ns, ExprPtr ts_expr) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::TIME_BUCKET;
        e->bucket_interval_ns = interval_ns;
        e->child = std::move(ts_expr);
        e->bound_type = ColumnType::TIMESTAMP_NS;
        return e;
    }

    static ExprPtr make_agg(AggFunc fn, ExprPtr arg) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::AGG;
        e->agg_func = fn;
        e->child = std::move(arg);
        return e;
    }

    static ExprPtr make_window(WindowFunc fn, ExprPtr arg, double param) {
        auto e = std::make_shared<Expr>();
        e->kind = Kind::WINDOW;
        e->win_func = fn;
        e->child = std::move(arg);
        e->win_param = param;
        e->bound_type = ColumnType::FLOAT64;
        return e;
    }
};

struct SelectItem {
    ExprPtr expr;
    std::string alias;
    bool is_star = false;
    std::string star_table;
};

enum class JoinKind {
    INNER,
    LEFT,
    ASOF_INNER,
    ASOF_LEFT,
};

struct JoinClause {
    JoinKind kind = JoinKind::INNER;
    std::string right_table;
    std::string right_alias;

    // Equi-join keys: (left_col, right_col) with optional aliases stripped at bind time
    struct KeyPair {
        std::string left_table;
        std::string left_col;
        std::string right_table;
        std::string right_col;
    };
    std::vector<KeyPair> eq_keys;

    // ASOF temporal condition: left_ts <op> right_ts [WITHIN within_ns]
    std::string asof_left_table;
    std::string asof_left_col;
    std::string asof_right_table;
    std::string asof_right_col;
    CmpOp asof_op = CmpOp::GE;  // default: left.ts >= right.ts (backward match)
    int64_t within_ns = -1;     // < 0 means unbounded
};

struct OrderByItem {
    ExprPtr expr;
    bool desc = false;
};

struct SelectQuery {
    std::vector<SelectItem> select_list;
    std::string from_table;
    std::string from_alias;
    std::optional<JoinClause> join;
    ExprPtr where_expr;
    std::vector<ExprPtr> group_by;
    ExprPtr having_expr;
    std::vector<OrderByItem> order_by;
    int64_t limit = -1;
};

}  // namespace chronovec
