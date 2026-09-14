#include "exec/operators/project.hpp"

#include "exec/operators/filter.hpp"

#include <cmath>
#include <deque>
#include <stdexcept>

namespace chronovec {

namespace {

ColumnType infer_expr_type(const ExprPtr& e, const TableSchema& in_schema) {
    if (!e) return ColumnType::INT64;
    switch (e->kind) {
        case Expr::Kind::COLUMN_REF:
            if (e->bound_col_idx >= 0 &&
                static_cast<size_t>(e->bound_col_idx) < in_schema.columns.size()) {
                return in_schema.columns[static_cast<size_t>(e->bound_col_idx)].type;
            }
            return e->bound_type;
        case Expr::Kind::LITERAL:
            return e->literal.type;
        case Expr::Kind::UNARY_NEG:
            return infer_expr_type(e->child, in_schema);
        case Expr::Kind::ARITH: {
            if (e->arith_op == ArithOp::DIV) return ColumnType::FLOAT64;
            ColumnType lt = infer_expr_type(e->left, in_schema);
            ColumnType rt = infer_expr_type(e->right, in_schema);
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
        case Expr::Kind::WINDOW:
            return ColumnType::FLOAT64;
        case Expr::Kind::CMP:
        case Expr::Kind::BETWEEN:
        case Expr::Kind::IN_LIST:
        case Expr::Kind::LOGIC:
        case Expr::Kind::NOT:
        case Expr::Kind::IS_NULL:
            return ColumnType::BOOL;
        case Expr::Kind::AGG:
            if (e->agg_func == AggFunc::COUNT_STAR || e->agg_func == AggFunc::COUNT) {
                return ColumnType::INT64;
            }
            if (e->agg_func == AggFunc::AVG || e->agg_func == AggFunc::STDDEV) {
                return ColumnType::FLOAT64;
            }
            return infer_expr_type(e->child, in_schema);
    }
    return ColumnType::INT64;
}

bool contains_window(const ExprPtr& e) {
    if (!e) return false;
    if (e->kind == Expr::Kind::WINDOW) return true;
    return contains_window(e->child) || contains_window(e->left) || contains_window(e->right);
}

}  // namespace

TableSchema ProjectOperator::infer_schema(const std::vector<SelectItem>& items,
                                          const TableSchema& input_schema) {
    TableSchema schema;
    for (size_t i = 0; i < items.size(); ++i) {
        const auto& item = items[i];
        ColumnSchema cs;
        cs.name = item.alias.empty() ? ("col_" + std::to_string(i)) : item.alias;
        cs.type = infer_expr_type(item.expr, input_schema);
        cs.nullable = true;
        schema.columns.push_back(std::move(cs));
    }
    return schema;
}

void ProjectOperator::apply_batch(const std::vector<SelectItem>& items, const VectorBatch& in,
                                  const TableSchema& out_schema, VectorBatch& out) {
    uint16_t n = in.sel.count;
    out.reset(std::max<uint16_t>(n, 1));
    out.raw_count = n;
    out.sel.set_identity(n);
    if (n == 0) return;

    for (size_t i = 0; i < items.size(); ++i) {
        out.columns[i].type = out_schema.columns[i].type;
        FilterOperator::eval_expr(items[i].expr, in, out.columns[i]);
    }
}

MaterializedTable ProjectOperator::apply_windows(const std::vector<SelectItem>& items,
                                                 const MaterializedTable& input) {
    MaterializedTable out;
    out.schema = infer_schema(items, input.schema);

    bool any_win = false;
    for (const auto& item : items) {
        if (contains_window(item.expr)) {
            any_win = true;
            break;
        }
    }

    if (!any_win) {
        for (const auto& b : input.batches) {
            if (b.sel.count == 0) continue;
            VectorBatch pb(out.schema);
            apply_batch(items, b, out.schema, pb);
            append_to_materialized(pb, out);
        }
        return out;
    }

    // Flatten active rows for sequential window calculation (EMA / ROLLING_STDDEV / Z_SCORE).
    uint64_t total = input.total_rows();
    if (total == 0) return out;

    // Evaluate non-window columns batchwise and compute window columns sequentially across all rows.
    std::vector<std::vector<double>> win_vals(items.size());
    std::vector<std::vector<uint8_t>> win_valid(items.size());

    for (size_t col_i = 0; col_i < items.size(); ++col_i) {
        if (items[col_i].expr->kind != Expr::Kind::WINDOW) continue;
        const auto& wexpr = items[col_i].expr;
        win_vals[col_i].resize(total, 0.0);
        win_valid[col_i].resize(total, 0);

        double param = wexpr->win_param;
        double alpha = (param > 0.0 && param < 1.0) ? param : (2.0 / (std::max(1.0, param) + 1.0));
        size_t win_len = static_cast<size_t>(std::max(1.0, std::round(param)));

        bool ema_init = false;
        double ema = 0.0;
        std::deque<double> ring;
        double sum = 0.0;
        double sum_sq = 0.0;
        uint64_t row_cursor = 0;

        for (const auto& b : input.batches) {
            if (b.sel.count == 0) continue;
            ColumnVector arg_vec;
            FilterOperator::eval_expr(wexpr->child, b, arg_vec);
            for (uint16_t r = 0; r < b.sel.count; ++r) {
                if (arg_vec.validity.is_null(r)) {
                    win_valid[col_i][row_cursor] = 0;
                    ++row_cursor;
                    continue;
                }
                double x = (arg_vec.type == ColumnType::FLOAT64)
                               ? arg_vec.f64_data[r]
                               : static_cast<double>(arg_vec.i64_data[r]);
                if (wexpr->win_func == WindowFunc::EMA) {
                    if (!ema_init) {
                        ema = x;
                        ema_init = true;
                    } else {
                        ema = alpha * x + (1.0 - alpha) * ema;
                    }
                    win_vals[col_i][row_cursor] = ema;
                    win_valid[col_i][row_cursor] = 1;
                } else {
                    ring.push_back(x);
                    sum += x;
                    sum_sq += x * x;
                    if (ring.size() > win_len) {
                        double old = ring.front();
                        ring.pop_front();
                        sum -= old;
                        sum_sq -= old * old;
                    }
                    double n = static_cast<double>(ring.size());
                    if (ring.size() < 2) {
                        win_valid[col_i][row_cursor] = 0;
                    } else {
                        double mean = sum / n;
                        double var = std::max(0.0, (sum_sq - (sum * sum) / n) / (n - 1.0));
                        double sd = std::sqrt(var);
                        if (wexpr->win_func == WindowFunc::ROLLING_STDDEV) {
                            win_vals[col_i][row_cursor] = sd;
                            win_valid[col_i][row_cursor] = 1;
                        } else {
                            // Z_SCORE
                            win_vals[col_i][row_cursor] = (sd > 0.0) ? ((x - mean) / sd) : 0.0;
                            win_valid[col_i][row_cursor] = 1;
                        }
                    }
                }
                ++row_cursor;
            }
        }
    }

    uint64_t row_cursor = 0;
    for (const auto& b : input.batches) {
        uint16_t n = b.sel.count;
        if (n == 0) continue;
        VectorBatch pb(out.schema);
        pb.raw_count = n;
        pb.sel.set_identity(n);
        for (size_t col_i = 0; col_i < items.size(); ++col_i) {
            if (items[col_i].expr->kind == Expr::Kind::WINDOW) {
                auto& dst = pb.columns[col_i];
                dst.type = ColumnType::FLOAT64;
                dst.reset(n);
                for (uint16_t r = 0; r < n; ++r) {
                    if (win_valid[col_i][row_cursor + r]) {
                        dst.f64_data[r] = win_vals[col_i][row_cursor + r];
                    } else {
                        dst.validity.set_null(r);
                    }
                }
            } else {
                pb.columns[col_i].type = out.schema.columns[col_i].type;
                FilterOperator::eval_expr(items[col_i].expr, b, pb.columns[col_i]);
            }
        }
        row_cursor += n;
        append_to_materialized(pb, out);
    }
    return out;
}

}  // namespace chronovec
