#include "exec/planner/physical_planner.hpp"

#include "exec/operators/asof_join.hpp"
#include "exec/operators/filter.hpp"
#include "exec/operators/hash_agg.hpp"
#include "exec/operators/project.hpp"
#include "exec/operators/radix_join.hpp"
#include "exec/operators/scan.hpp"
#include "exec/operators/topn.hpp"

#include <algorithm>
#include <chrono>
#include <set>
#include <sstream>
#include <stdexcept>
#include <unordered_map>

namespace chronovec {

namespace {

ExprPtr clone_expr(const ExprPtr& e) {
    if (!e) return nullptr;
    auto c = std::make_shared<Expr>(*e);
    c->child = clone_expr(e->child);
    c->left = clone_expr(e->left);
    c->right = clone_expr(e->right);
    c->low = clone_expr(e->low);
    c->high = clone_expr(e->high);
    return c;
}

bool expr_equals(const ExprPtr& a, const ExprPtr& b) {
    if (!a && !b) return true;
    if (!a || !b) return false;
    if (a->kind != b->kind) return false;
    switch (a->kind) {
        case Expr::Kind::COLUMN_REF:
            return a->table_alias == b->table_alias && a->col_name == b->col_name &&
                   a->bound_col_idx == b->bound_col_idx;
        case Expr::Kind::LITERAL:
            return a->literal.is_null == b->literal.is_null && a->literal.type == b->literal.type &&
                   a->literal.i64 == b->literal.i64 && a->literal.f64 == b->literal.f64 &&
                   a->literal.b == b->literal.b && a->literal.str == b->literal.str;
        case Expr::Kind::UNARY_NEG:
            return expr_equals(a->child, b->child);
        case Expr::Kind::NOT:
            return expr_equals(a->child, b->child);
        case Expr::Kind::IS_NULL:
            return a->is_not_null == b->is_not_null && expr_equals(a->child, b->child);
        case Expr::Kind::ARITH:
            return a->arith_op == b->arith_op && expr_equals(a->left, b->left) &&
                   expr_equals(a->right, b->right);
        case Expr::Kind::CMP:
            return a->cmp_op == b->cmp_op && expr_equals(a->left, b->left) &&
                   expr_equals(a->right, b->right);
        case Expr::Kind::LOGIC:
            return a->logic_op == b->logic_op && expr_equals(a->left, b->left) &&
                   expr_equals(a->right, b->right);
        case Expr::Kind::TIME_BUCKET:
            return a->bucket_interval_ns == b->bucket_interval_ns &&
                   expr_equals(a->child, b->child);
        case Expr::Kind::AGG:
            return a->agg_func == b->agg_func && expr_equals(a->child, b->child);
        case Expr::Kind::WINDOW:
            return a->win_func == b->win_func && a->win_param == b->win_param &&
                   expr_equals(a->child, b->child);
        case Expr::Kind::BETWEEN:
            return expr_equals(a->child, b->child) && expr_equals(a->low, b->low) &&
                   expr_equals(a->high, b->high);
        case Expr::Kind::IN_LIST:
            return false;
    }
    return false;
}

bool contains_agg(const ExprPtr& e) {
    if (!e) return false;
    if (e->kind == Expr::Kind::AGG) return true;
    return contains_agg(e->child) || contains_agg(e->left) || contains_agg(e->right) ||
           contains_agg(e->low) || contains_agg(e->high);
}

struct TableBinding {
    std::string name;
    std::string alias;
    TableMetadata meta;
    size_t col_offset = 0;  // offset in combined schema (0 for left, left.cols for right)

    bool matches_alias(std::string_view ta) const noexcept {
        if (ta.empty()) return true;
        return ta == alias || ta == name;
    }
};

// Substitutes SELECT aliases inside GROUP BY expressions (e.g., `GROUP BY bucket`).
ExprPtr substitute_aliases(const ExprPtr& e,
                           const std::unordered_map<std::string, ExprPtr>& alias_map) {
    if (!e) return nullptr;
    if (e->kind == Expr::Kind::COLUMN_REF && e->table_alias.empty()) {
        auto it = alias_map.find(e->col_name);
        if (it != alias_map.end()) {
            return clone_expr(it->second);
        }
    }
    auto c = std::make_shared<Expr>(*e);
    c->child = substitute_aliases(e->child, alias_map);
    c->left = substitute_aliases(e->left, alias_map);
    c->right = substitute_aliases(e->right, alias_map);
    c->low = substitute_aliases(e->low, alias_map);
    c->high = substitute_aliases(e->high, alias_map);
    return c;
}

// Binds COLUMN_REF nodes against left/right TableBindings, returning which side (0=left, 1=right) was referenced.
int bind_expr_tables(const ExprPtr& e, const TableBinding& left, const TableBinding* right,
                     std::set<uint16_t>& left_cols, std::set<uint16_t>& right_cols) {
    if (!e) return 0;
    if (e->kind == Expr::Kind::COLUMN_REF) {
        int32_t lidx = left.matches_alias(e->table_alias)
                           ? left.meta.schema.find_column(e->col_name)
                           : -1;
        int32_t ridx = (right && right->matches_alias(e->table_alias))
                           ? right->meta.schema.find_column(e->col_name)
                           : -1;
        if (lidx >= 0 && ridx >= 0 && e->table_alias.empty()) {
            throw std::runtime_error("Ambiguous column reference: " + e->col_name);
        }
        if (lidx >= 0) {
            e->bound_col_idx = lidx;
            e->bound_type = left.meta.schema.columns[static_cast<size_t>(lidx)].type;
            left_cols.insert(static_cast<uint16_t>(lidx));
            return 1;
        }
        if (ridx >= 0) {
            e->bound_col_idx = static_cast<int32_t>(left.meta.schema.columns.size()) + ridx;
            e->bound_type = right->meta.schema.columns[static_cast<size_t>(ridx)].type;
            right_cols.insert(static_cast<uint16_t>(ridx));
            return 2;
        }
        throw std::runtime_error("Unknown column: " +
                                 (e->table_alias.empty() ? e->col_name
                                                         : e->table_alias + "." + e->col_name));
    }
    int mask = 0;
    mask |= bind_expr_tables(e->child, left, right, left_cols, right_cols);
    mask |= bind_expr_tables(e->left, left, right, left_cols, right_cols);
    mask |= bind_expr_tables(e->right, left, right, left_cols, right_cols);
    mask |= bind_expr_tables(e->low, left, right, left_cols, right_cols);
    mask |= bind_expr_tables(e->high, left, right, left_cols, right_cols);
    return mask;
}

// Remaps `bound_col_idx` from global table index to projected schema index.
void remap_expr_cols(const ExprPtr& e, const std::unordered_map<int32_t, int32_t>& mapping) {
    if (!e) return;
    if (e->kind == Expr::Kind::COLUMN_REF) {
        auto it = mapping.find(e->bound_col_idx);
        if (it == mapping.end()) {
            throw std::logic_error("Column missing from projection map: " + e->col_name);
        }
        e->bound_col_idx = it->second;
    }
    remap_expr_cols(e->child, mapping);
    remap_expr_cols(e->left, mapping);
    remap_expr_cols(e->right, mapping);
    remap_expr_cols(e->low, mapping);
    remap_expr_cols(e->high, mapping);
}

void split_and_conjuncts(const ExprPtr& e, std::vector<ExprPtr>& out) {
    if (!e) return;
    if (e->kind == Expr::Kind::LOGIC && e->logic_op == LogicOp::AND) {
        split_and_conjuncts(e->left, out);
        split_and_conjuncts(e->right, out);
    } else {
        out.push_back(e);
    }
}

ExprPtr combine_and(const std::vector<ExprPtr>& parts) {
    if (parts.empty()) return nullptr;
    ExprPtr cur = parts[0];
    for (size_t i = 1; i < parts.size(); ++i) {
        cur = Expr::make_logic(LogicOp::AND, std::move(cur), parts[i]);
    }
    return cur;
}

int expr_table_mask(const ExprPtr& e, size_t left_num_cols) {
    if (!e) return 0;
    if (e->kind == Expr::Kind::COLUMN_REF) {
        return (static_cast<size_t>(e->bound_col_idx) < left_num_cols) ? 1 : 2;
    }
    int m = 0;
    m |= expr_table_mask(e->child, left_num_cols);
    m |= expr_table_mask(e->left, left_num_cols);
    m |= expr_table_mask(e->right, left_num_cols);
    m |= expr_table_mask(e->low, left_num_cols);
    m |= expr_table_mask(e->high, left_num_cols);
    return m;
}

// Rewrites an expression referencing `right` table indices (offset by left_num_cols) to 0-based right indices.
void shift_right_indices(const ExprPtr& e, size_t left_num_cols) {
    if (!e) return;
    if (e->kind == Expr::Kind::COLUMN_REF) {
        e->bound_col_idx -= static_cast<int32_t>(left_num_cols);
    }
    shift_right_indices(e->child, left_num_cols);
    shift_right_indices(e->left, left_num_cols);
    shift_right_indices(e->right, left_num_cols);
    shift_right_indices(e->low, left_num_cols);
    shift_right_indices(e->high, left_num_cols);
}

ColumnType infer_bound_type(const ExprPtr& e, const TableSchema& schema) {
    if (!e) return ColumnType::INT64;
    switch (e->kind) {
        case Expr::Kind::COLUMN_REF:
            return schema.columns.at(static_cast<size_t>(e->bound_col_idx)).type;
        case Expr::Kind::LITERAL:
            return e->literal.type;
        case Expr::Kind::UNARY_NEG:
            return infer_bound_type(e->child, schema);
        case Expr::Kind::ARITH: {
            if (e->arith_op == ArithOp::DIV) return ColumnType::FLOAT64;
            ColumnType lt = infer_bound_type(e->left, schema);
            ColumnType rt = infer_bound_type(e->right, schema);
            if (lt == ColumnType::FLOAT64 || rt == ColumnType::FLOAT64) return ColumnType::FLOAT64;
            if (lt == ColumnType::TIMESTAMP_NS && rt == ColumnType::TIMESTAMP_NS &&
                e->arith_op == ArithOp::SUB) {
                return ColumnType::INT64;
            }
            if (lt == ColumnType::TIMESTAMP_NS || rt == ColumnType::TIMESTAMP_NS) {
                return ColumnType::TIMESTAMP_NS;
            }
            return ColumnType::INT64;
        }
        case Expr::Kind::TIME_BUCKET:
            return ColumnType::TIMESTAMP_NS;
        case Expr::Kind::AGG:
            if (e->agg_func == AggFunc::COUNT_STAR || e->agg_func == AggFunc::COUNT) {
                return ColumnType::INT64;
            }
            if (e->agg_func == AggFunc::AVG || e->agg_func == AggFunc::STDDEV) {
                return ColumnType::FLOAT64;
            }
            return infer_bound_type(e->child, schema);
        default:
            return ColumnType::BOOL;
    }
}

void collect_aggs(const ExprPtr& e, const TableSchema& in_schema, std::vector<AggSpec>& aggs) {
    if (!e) return;
    if (e->kind == Expr::Kind::AGG) {
        for (const auto& existing : aggs) {
            if (existing.func == e->agg_func && expr_equals(existing.arg, e->child)) return;
        }
        AggSpec spec;
        spec.func = e->agg_func;
        spec.arg = e->child;
        spec.out_name = "__agg_" + std::to_string(aggs.size());
        if (spec.func == AggFunc::COUNT_STAR || spec.func == AggFunc::COUNT) {
            spec.out_type = ColumnType::INT64;
        } else if (spec.func == AggFunc::AVG || spec.func == AggFunc::STDDEV) {
            spec.out_type = ColumnType::FLOAT64;
        } else {
            spec.out_type = infer_bound_type(spec.arg, in_schema);
        }
        aggs.push_back(std::move(spec));
        return;
    }
    collect_aggs(e->child, in_schema, aggs);
    collect_aggs(e->left, in_schema, aggs);
    collect_aggs(e->right, in_schema, aggs);
    collect_aggs(e->low, in_schema, aggs);
    collect_aggs(e->high, in_schema, aggs);
}

ExprPtr rewrite_post_agg(const ExprPtr& e, const std::vector<ExprPtr>& group_exprs,
                         const std::vector<AggSpec>& aggs, const TableSchema& agg_schema) {
    if (!e) return nullptr;
    for (size_t k = 0; k < group_exprs.size(); ++k) {
        if (expr_equals(e, group_exprs[k])) {
            auto ref = Expr::make_col("", agg_schema.columns[k].name);
            ref->bound_col_idx = static_cast<int32_t>(k);
            ref->bound_type = agg_schema.columns[k].type;
            return ref;
        }
    }
    if (e->kind == Expr::Kind::AGG) {
        for (size_t a = 0; a < aggs.size(); ++a) {
            if (aggs[a].func == e->agg_func && expr_equals(aggs[a].arg, e->child)) {
                size_t col_i = group_exprs.size() + a;
                auto ref = Expr::make_col("", agg_schema.columns[col_i].name);
                ref->bound_col_idx = static_cast<int32_t>(col_i);
                ref->bound_type = agg_schema.columns[col_i].type;
                return ref;
            }
        }
        throw std::logic_error("Aggregate expression missing in rewrite_post_agg");
    }
    auto c = std::make_shared<Expr>(*e);
    c->child = rewrite_post_agg(e->child, group_exprs, aggs, agg_schema);
    c->left = rewrite_post_agg(e->left, group_exprs, aggs, agg_schema);
    c->right = rewrite_post_agg(e->right, group_exprs, aggs, agg_schema);
    c->low = rewrite_post_agg(e->low, group_exprs, aggs, agg_schema);
    c->high = rewrite_post_agg(e->high, group_exprs, aggs, agg_schema);
    return c;
}

}  // namespace

MaterializedTable PhysicalPlanner::execute(const Catalog& catalog, const SelectQuery& raw_query,
                                          MorselPool& pool, ExplainMetrics& metrics) {
    auto t0 = std::chrono::steady_clock::now();
    metrics = ExplainMetrics{};

    SelectQuery query = raw_query;
    TableBinding left_bind;
    left_bind.name = query.from_table;
    left_bind.alias = query.from_alias.empty() ? query.from_table : query.from_alias;
    left_bind.meta = catalog.get_table(query.from_table);

    std::optional<TableBinding> right_bind;
    if (query.join.has_value()) {
        TableBinding rb;
        rb.name = query.join->right_table;
        rb.alias = query.join->right_alias.empty() ? query.join->right_table : query.join->right_alias;
        rb.meta = catalog.get_table(query.join->right_table);
        rb.col_offset = left_bind.meta.schema.columns.size();
        right_bind = std::move(rb);
    }

    // Expand `*` or `t.*` in SELECT list.
    std::vector<SelectItem> expanded_select;
    for (const auto& item : query.select_list) {
        if (!item.is_star) {
            expanded_select.push_back(item);
            continue;
        }
        auto emit_tbl = [&](const TableBinding& tb) {
            for (const auto& c : tb.meta.schema.columns) {
                SelectItem si;
                si.expr = Expr::make_col(tb.alias, c.name);
                si.alias = c.name;
                expanded_select.push_back(std::move(si));
            }
        };
        if (item.star_table.empty()) {
            emit_tbl(left_bind);
            if (right_bind) emit_tbl(*right_bind);
        } else if (left_bind.matches_alias(item.star_table)) {
            emit_tbl(left_bind);
        } else if (right_bind && right_bind->matches_alias(item.star_table)) {
            emit_tbl(*right_bind);
        } else {
            throw std::runtime_error("Unknown table alias in .*: " + item.star_table);
        }
    }
    query.select_list = std::move(expanded_select);

    // Build alias map for GROUP BY / ORDER BY resolution.
    std::unordered_map<std::string, ExprPtr> select_alias_exprs;
    std::unordered_map<std::string, size_t> select_alias_idx;
    for (size_t i = 0; i < query.select_list.size(); ++i) {
        if (!query.select_list[i].alias.empty()) {
            select_alias_exprs[query.select_list[i].alias] = query.select_list[i].expr;
            select_alias_idx[query.select_list[i].alias] = i;
        }
    }

    for (auto& gb : query.group_by) {
        gb = substitute_aliases(gb, select_alias_exprs);
    }

    // Bind all expressions and track referenced columns for projection pushdown.
    std::set<uint16_t> left_ref_cols;
    std::set<uint16_t> right_ref_cols;
    const TableBinding* rptr = right_bind ? &(*right_bind) : nullptr;

    for (auto& si : query.select_list) {
        bind_expr_tables(si.expr, left_bind, rptr, left_ref_cols, right_ref_cols);
    }
    if (query.where_expr) {
        bind_expr_tables(query.where_expr, left_bind, rptr, left_ref_cols, right_ref_cols);
    }
    for (auto& gb : query.group_by) {
        bind_expr_tables(gb, left_bind, rptr, left_ref_cols, right_ref_cols);
    }
    if (query.having_expr) {
        bind_expr_tables(query.having_expr, left_bind, rptr, left_ref_cols, right_ref_cols);
    }

    // Bind ORDER BY items (either to SELECT alias or underlying table columns).
    std::vector<int32_t> order_to_select_idx(query.order_by.size(), -1);
    for (size_t i = 0; i < query.order_by.size(); ++i) {
        auto& ob = query.order_by[i];
        if (ob.expr->kind == Expr::Kind::COLUMN_REF && ob.expr->table_alias.empty()) {
            auto it = select_alias_idx.find(ob.expr->col_name);
            if (it != select_alias_idx.end()) {
                order_to_select_idx[i] = static_cast<int32_t>(it->second);
                continue;
            }
        }
        bind_expr_tables(ob.expr, left_bind, rptr, left_ref_cols, right_ref_cols);
    }

    // Bind JOIN ON keys & ASOF timestamp columns.
    std::vector<std::pair<uint16_t, uint16_t>> join_key_table_idxs;
    uint16_t asof_left_table_col = 0;
    uint16_t asof_right_table_col = 0;
    if (query.join.has_value()) {
        for (const auto& kp : query.join->eq_keys) {
            auto resolve_side = [&](std::string_view ta, std::string_view col) -> std::pair<bool, uint16_t> {
                bool ml = left_bind.matches_alias(ta);
                bool mr = right_bind->matches_alias(ta);
                int32_t li = ml ? left_bind.meta.schema.find_column(col) : -1;
                int32_t ri = mr ? right_bind->meta.schema.find_column(col) : -1;
                if (li >= 0 && ri < 0) return {true, static_cast<uint16_t>(li)};
                if (ri >= 0 && li < 0) return {false, static_cast<uint16_t>(ri)};
                throw std::runtime_error("Cannot resolve join key column: " + std::string(col));
            };
            auto [l_is_left, l_col] = resolve_side(kp.left_table, kp.left_col);
            auto [r_is_left, r_col] = resolve_side(kp.right_table, kp.right_col);
            if (l_is_left && !r_is_left) {
                left_ref_cols.insert(l_col);
                right_ref_cols.insert(r_col);
                join_key_table_idxs.emplace_back(l_col, r_col);
            } else if (!l_is_left && r_is_left) {
                left_ref_cols.insert(r_col);
                right_ref_cols.insert(l_col);
                join_key_table_idxs.emplace_back(r_col, l_col);
            } else {
                throw std::runtime_error("Join key must reference one left and one right column");
            }
        }
        if (query.join->kind == JoinKind::ASOF_INNER || query.join->kind == JoinKind::ASOF_LEFT) {
            int32_t li = left_bind.meta.schema.find_column(query.join->asof_left_col);
            int32_t ri = right_bind->meta.schema.find_column(query.join->asof_right_col);
            if (li < 0 || ri < 0) {
                // Handle reversed operand order in ON clause: r.ts <= l.ts
                li = left_bind.meta.schema.find_column(query.join->asof_right_col);
                ri = right_bind->meta.schema.find_column(query.join->asof_left_col);
                if (li < 0 || ri < 0) {
                    throw std::runtime_error("Cannot resolve ASOF timestamp columns");
                }
                switch (query.join->asof_op) {
                    case CmpOp::GE: query.join->asof_op = CmpOp::LE; break;
                    case CmpOp::GT: query.join->asof_op = CmpOp::LT; break;
                    case CmpOp::LE: query.join->asof_op = CmpOp::GE; break;
                    case CmpOp::LT: query.join->asof_op = CmpOp::GT; break;
                    default: break;
                }
            }
            asof_left_table_col = static_cast<uint16_t>(li);
            asof_right_table_col = static_cast<uint16_t>(ri);
            left_ref_cols.insert(asof_left_table_col);
            right_ref_cols.insert(asof_right_table_col);
        }
    }

    // Ensure at least column 0 is projected (e.g. for `SELECT COUNT(*) FROM t`).
    if (left_ref_cols.empty()) left_ref_cols.insert(0);
    if (right_bind && right_ref_cols.empty()) right_ref_cols.insert(0);

    std::vector<uint16_t> left_proj(left_ref_cols.begin(), left_ref_cols.end());
    std::vector<uint16_t> right_proj(right_ref_cols.begin(), right_ref_cols.end());

    // Build global-index -> scan/joined-index mapping.
    std::unordered_map<int32_t, int32_t> global_to_proj;
    for (size_t i = 0; i < left_proj.size(); ++i) {
        global_to_proj[static_cast<int32_t>(left_proj[i])] = static_cast<int32_t>(i);
    }
    if (right_bind) {
        for (size_t i = 0; i < right_proj.size(); ++i) {
            int32_t g = static_cast<int32_t>(left_bind.meta.schema.columns.size() + right_proj[i]);
            global_to_proj[g] = static_cast<int32_t>(left_proj.size() + i);
        }
    }

    // Split WHERE predicates for pushdown + ZoneMap pruning.
    std::vector<ExprPtr> left_preds_zm, right_preds_zm, post_join_preds;
    if (query.where_expr) {
        std::vector<ExprPtr> conj;
        split_and_conjuncts(query.where_expr, conj);
        size_t lcols = left_bind.meta.schema.columns.size();
        for (const auto& c : conj) {
            int mask = expr_table_mask(c, lcols);
            if (mask == 1 || mask == 0) {
                left_preds_zm.push_back(c);
            } else if (mask == 2 && query.join.has_value() &&
                       (query.join->kind == JoinKind::INNER ||
                        query.join->kind == JoinKind::ASOF_INNER)) {
                auto rc = clone_expr(c);
                shift_right_indices(rc, lcols);
                right_preds_zm.push_back(std::move(rc));
            } else {
                post_join_preds.push_back(c);
            }
        }
    }

    ExprPtr left_zm_filter = combine_and(left_preds_zm);
    ExprPtr left_batch_filter = clone_expr(left_zm_filter);
    if (left_batch_filter) {
        std::unordered_map<int32_t, int32_t> lmap;
        for (size_t i = 0; i < left_proj.size(); ++i) {
            lmap[static_cast<int32_t>(left_proj[i])] = static_cast<int32_t>(i);
        }
        remap_expr_cols(left_batch_filter, lmap);
    }

    ExprPtr right_zm_filter = combine_and(right_preds_zm);
    ExprPtr right_batch_filter = clone_expr(right_zm_filter);
    if (right_batch_filter && right_bind) {
        std::unordered_map<int32_t, int32_t> rmap;
        for (size_t i = 0; i < right_proj.size(); ++i) {
            rmap[static_cast<int32_t>(right_proj[i])] = static_cast<int32_t>(i);
        }
        remap_expr_cols(right_batch_filter, rmap);
    }

    // Remap SELECT, GROUP BY, HAVING, ORDER BY, post_join_preds to combined projected schema.
    for (auto& si : query.select_list) remap_expr_cols(si.expr, global_to_proj);
    for (auto& gb : query.group_by) remap_expr_cols(gb, global_to_proj);
    if (query.having_expr) remap_expr_cols(query.having_expr, global_to_proj);
    for (size_t i = 0; i < query.order_by.size(); ++i) {
        if (order_to_select_idx[i] < 0) {
            remap_expr_cols(query.order_by[i].expr, global_to_proj);
        }
    }
    ExprPtr post_join_filter = combine_and(post_join_preds);
    if (post_join_filter) remap_expr_cols(post_join_filter, global_to_proj);

    bool has_agg = !query.group_by.empty() || query.having_expr != nullptr;
    if (!has_agg) {
        for (const auto& si : query.select_list) {
            if (contains_agg(si.expr)) {
                has_agg = true;
                break;
            }
        }
    }

    std::ostringstream plan_ss;
    TableScanOperator left_scan(catalog.db_dir(), left_bind.meta, left_proj, left_zm_filter);
    TableSchema base_schema = left_scan.output_schema();

    MaterializedTable stage_table;
    bool directly_aggregated = false;

    std::vector<AggSpec> aggs;
    TableSchema agg_out_schema;
    std::vector<std::string> group_names;
    std::vector<ColumnType> key_types;

    auto setup_agg_meta = [&](const TableSchema& in_schema) {
        for (size_t k = 0; k < query.group_by.size(); ++k) {
            group_names.push_back("__grp_" + std::to_string(k));
            key_types.push_back(infer_bound_type(query.group_by[k], in_schema));
        }
        for (const auto& si : query.select_list) collect_aggs(si.expr, in_schema, aggs);
        if (query.having_expr) collect_aggs(query.having_expr, in_schema, aggs);
        for (size_t i = 0; i < query.order_by.size(); ++i) {
            if (order_to_select_idx[i] < 0) collect_aggs(query.order_by[i].expr, in_schema, aggs);
        }
        agg_out_schema = MorselHashAggregate::infer_schema(query.group_by, group_names, aggs, in_schema);
    };

    if (!query.join.has_value()) {
        if (has_agg) {
            setup_agg_meta(base_schema);
            plan_ss << "TableScan(" << left_bind.name << ")";
            if (left_batch_filter) plan_ss << " -> Filter";
            plan_ss << " -> MorselHashAgg(" << pool.num_threads() << "t)";

            std::vector<WorkerAggTable> workers;
            workers.reserve(pool.num_threads());
            for (size_t w = 0; w < pool.num_threads(); ++w) {
                workers.emplace_back(query.group_by, aggs, key_types);
            }
            left_scan.scan_parallel(pool, [&](size_t worker_id, VectorBatch& batch) {
                if (left_batch_filter) FilterOperator::apply(left_batch_filter, batch);
                if (batch.sel.count > 0) workers[worker_id].consume(batch);
            });
            left_scan.collect_metrics(metrics);
            stage_table = MorselHashAggregate::merge_workers(
                workers, agg_out_schema, query.group_by.empty(), aggs);
            directly_aggregated = true;
        } else {
            plan_ss << "TableScan(" << left_bind.name << ")";
            if (left_batch_filter) plan_ss << " -> Filter";
            std::vector<MaterializedTable> local_parts(pool.num_threads());
            for (auto& lp : local_parts) lp.schema = base_schema;
            left_scan.scan_parallel(pool, [&](size_t worker_id, VectorBatch& batch) {
                if (left_batch_filter) FilterOperator::apply(left_batch_filter, batch);
                if (batch.sel.count > 0) append_to_materialized(batch, local_parts[worker_id]);
            });
            left_scan.collect_metrics(metrics);
            stage_table.schema = base_schema;
            for (auto& lp : local_parts) {
                for (auto& b : lp.batches) stage_table.batches.push_back(std::move(b));
            }
        }
    } else {
        TableScanOperator right_scan(catalog.db_dir(), right_bind->meta, right_proj, right_zm_filter);
        for (const auto& cs : right_scan.output_schema().columns) {
            base_schema.columns.push_back(cs);
        }

        auto scan_to_mat = [&](const TableScanOperator& sc, const ExprPtr& bf) {
            std::vector<MaterializedTable> parts(pool.num_threads());
            for (auto& p : parts) p.schema = sc.output_schema();
            sc.scan_parallel(pool, [&](size_t wid, VectorBatch& b) {
                if (bf) FilterOperator::apply(bf, b);
                if (b.sel.count > 0) append_to_materialized(b, parts[wid]);
            });
            sc.collect_metrics(metrics);
            MaterializedTable m;
            m.schema = sc.output_schema();
            for (auto& p : parts) {
                for (auto& b : p.batches) m.batches.push_back(std::move(b));
            }
            return m;
        };

        MaterializedTable left_mat = scan_to_mat(left_scan, left_batch_filter);
        MaterializedTable right_mat = scan_to_mat(right_scan, right_batch_filter);

        // Remap join key indices from table column indices to projected scan column indices.
        std::unordered_map<uint16_t, uint16_t> l_proj_map, r_proj_map;
        for (size_t i = 0; i < left_proj.size(); ++i) l_proj_map[left_proj[i]] = static_cast<uint16_t>(i);
        for (size_t i = 0; i < right_proj.size(); ++i) r_proj_map[right_proj[i]] = static_cast<uint16_t>(i);

        std::vector<std::pair<uint16_t, uint16_t>> proj_join_keys;
        for (const auto& [lk, rk] : join_key_table_idxs) {
            proj_join_keys.emplace_back(l_proj_map.at(lk), r_proj_map.at(rk));
        }

        if (query.join->kind == JoinKind::INNER || query.join->kind == JoinKind::LEFT) {
            bool is_left = (query.join->kind == JoinKind::LEFT);
            plan_ss << "GraceRadixHashJoin(" << (is_left ? "LEFT" : "INNER") << ")";
            stage_table = GraceRadixHashJoin::execute(left_mat, right_mat, proj_join_keys, is_left,
                                                      base_schema, pool);
        } else {
            bool is_left = (query.join->kind == JoinKind::ASOF_LEFT);
            bool l_sorted = left_scan.is_column_sorted(asof_left_table_col);
            bool r_sorted = right_scan.is_column_sorted(asof_right_table_col);
            plan_ss << "AsofJoin(" << (is_left ? "LEFT" : "INNER")
                    << ", sorted=" << (l_sorted && r_sorted ? "true" : "false") << ")";
            stage_table = AsofJoinOperator::execute(
                left_mat, right_mat, proj_join_keys, l_proj_map.at(asof_left_table_col),
                r_proj_map.at(asof_right_table_col), query.join->asof_op, query.join->within_ns,
                is_left, l_sorted, r_sorted, base_schema, pool);
        }

        if (post_join_filter) {
            for (auto& b : stage_table.batches) {
                FilterOperator::apply(post_join_filter, b);
            }
        }
    }

    // If join produced rows and query has aggregation, aggregate now in parallel.
    if (has_agg && !directly_aggregated) {
        setup_agg_meta(base_schema);
        plan_ss << " -> MorselHashAgg(" << pool.num_threads() << "t)";
        std::vector<WorkerAggTable> workers;
        workers.reserve(pool.num_threads());
        for (size_t w = 0; w < pool.num_threads(); ++w) {
            workers.emplace_back(query.group_by, aggs, key_types);
        }
        pool.parallel_for(stage_table.batches.size(), [&](size_t wid, size_t bidx) {
            if (stage_table.batches[bidx].sel.count > 0) {
                workers[wid].consume(stage_table.batches[bidx]);
            }
        });
        stage_table = MorselHashAggregate::merge_workers(
            workers, agg_out_schema, query.group_by.empty(), aggs);
    }

    // Rewrite expressions if aggregated, and apply HAVING.
    if (has_agg) {
        for (auto& si : query.select_list) {
            si.expr = rewrite_post_agg(si.expr, query.group_by, aggs, agg_out_schema);
        }
        if (query.having_expr) {
            auto rewritten_having =
                rewrite_post_agg(query.having_expr, query.group_by, aggs, agg_out_schema);
            for (auto& b : stage_table.batches) {
                FilterOperator::apply(rewritten_having, b);
            }
            plan_ss << " -> Having";
        }
        for (size_t i = 0; i < query.order_by.size(); ++i) {
            if (order_to_select_idx[i] < 0) {
                query.order_by[i].expr =
                    rewrite_post_agg(query.order_by[i].expr, query.group_by, aggs, agg_out_schema);
            }
        }
    }

    // Attach any non-SELECT ORDER BY expressions as temporary trailing projection columns.
    size_t visible_cols = query.select_list.size();
    std::vector<TopNSortOperator::SortKey> sort_keys;
    for (size_t i = 0; i < query.order_by.size(); ++i) {
        TopNSortOperator::SortKey sk;
        sk.desc = query.order_by[i].desc;
        if (order_to_select_idx[i] >= 0) {
            sk.col_idx = static_cast<uint16_t>(order_to_select_idx[i]);
        } else {
            sk.col_idx = static_cast<uint16_t>(query.select_list.size());
            SelectItem hidden;
            hidden.expr = query.order_by[i].expr;
            hidden.alias = "__ord_" + std::to_string(i);
            query.select_list.push_back(std::move(hidden));
        }
        sort_keys.push_back(sk);
    }

    MaterializedTable projected = ProjectOperator::apply_windows(query.select_list, stage_table);
    plan_ss << " -> Project";

    if (!sort_keys.empty() || query.limit >= 0) {
        projected = TopNSortOperator::execute(projected, sort_keys, query.limit);
        plan_ss << (query.limit >= 0 ? " -> TopN(" + std::to_string(query.limit) + ")" : " -> Sort");
    }

    // Trim any hidden ORDER BY columns.
    if (projected.schema.columns.size() > visible_cols) {
        projected.schema.columns.resize(visible_cols);
        for (auto& b : projected.batches) {
            b.columns.resize(visible_cols);
        }
    }

    auto t1 = std::chrono::steady_clock::now();
    metrics.rows_returned = projected.total_rows();
    metrics.elapsed_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    metrics.plan_summary = plan_ss.str();
    return projected;
}

}  // namespace chronovec
