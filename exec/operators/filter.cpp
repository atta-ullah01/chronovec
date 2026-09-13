#include "exec/operators/filter.hpp"

#include <cmath>
#include <stdexcept>

namespace chronovec {

namespace {

int compare_values(const Value& a, const Value& b) {
    if (a.type == ColumnType::STRING && b.type == ColumnType::STRING) {
        if (a.str < b.str) return -1;
        if (a.str > b.str) return 1;
        return 0;
    }
    if ((a.type == ColumnType::INT64 || a.type == ColumnType::TIMESTAMP_NS) &&
        (b.type == ColumnType::INT64 || b.type == ColumnType::TIMESTAMP_NS)) {
        if (a.i64 < b.i64) return -1;
        if (a.i64 > b.i64) return 1;
        return 0;
    }
    if (a.type == ColumnType::BOOL && b.type == ColumnType::BOOL) {
        if (a.b == b.b) return 0;
        return a.b ? 1 : -1;
    }
    double da = a.as_double();
    double db = b.as_double();
    if (da < db) return -1;
    if (da > db) return 1;
    return 0;
}

bool eval_cmp_op(CmpOp op, int cmp) noexcept {
    switch (op) {
        case CmpOp::EQ: return cmp == 0;
        case CmpOp::NE: return cmp != 0;
        case CmpOp::LT: return cmp < 0;
        case CmpOp::LE: return cmp <= 0;
        case CmpOp::GT: return cmp > 0;
        case CmpOp::GE: return cmp >= 0;
    }
    return false;
}

bool eval_cmp_vals(CmpOp op, const Value& a, const Value& b) {
    if (a.type == ColumnType::FLOAT64 || b.type == ColumnType::FLOAT64) {
        double da = a.as_double();
        double db = b.as_double();
        if (std::isnan(da) || std::isnan(db)) {
            return op == CmpOp::NE;
        }
    }
    return eval_cmp_op(op, compare_values(a, b));
}

// Fast-path for `col = 'str'` or `col = i64` on dictionary-encoded ColumnVector.
bool try_dict_eq_fastpath(const ExprPtr& pred, VectorBatch& batch) {
    if (!pred || pred->kind != Expr::Kind::CMP ||
        (pred->cmp_op != CmpOp::EQ && pred->cmp_op != CmpOp::NE)) {
        return false;
    }
    const Expr* col_e = nullptr;
    const Expr* lit_e = nullptr;
    if (pred->left->kind == Expr::Kind::COLUMN_REF && pred->right->kind == Expr::Kind::LITERAL) {
        col_e = pred->left.get();
        lit_e = pred->right.get();
    } else if (pred->right->kind == Expr::Kind::COLUMN_REF && pred->left->kind == Expr::Kind::LITERAL) {
        col_e = pred->right.get();
        lit_e = pred->left.get();
    } else {
        return false;
    }
    if (col_e->bound_col_idx < 0 || lit_e->literal.is_null) return false;

    const auto& col = batch.columns[static_cast<size_t>(col_e->bound_col_idx)];
    if (!col.is_dict_encoded) return false;

    int32_t target_code = -1;
    if (col.type == ColumnType::STRING && col.dict_strings && lit_e->literal.type == ColumnType::STRING) {
        for (size_t k = 0; k < col.dict_strings->size(); ++k) {
            if ((*col.dict_strings)[k] == lit_e->literal.str) {
                target_code = static_cast<int32_t>(k);
                break;
            }
        }
    } else if ((col.type == ColumnType::INT64 || col.type == ColumnType::TIMESTAMP_NS) &&
               col.dict_i64 &&
               (lit_e->literal.type == ColumnType::INT64 ||
                lit_e->literal.type == ColumnType::TIMESTAMP_NS)) {
        for (size_t k = 0; k < col.dict_i64->size(); ++k) {
            if ((*col.dict_i64)[k] == lit_e->literal.i64) {
                target_code = static_cast<int32_t>(k);
                break;
            }
        }
    } else {
        return false;
    }

    uint16_t out_n = 0;
    uint16_t n = batch.sel.count;
    if (pred->cmp_op == CmpOp::EQ) {
        if (target_code < 0) {
            batch.sel.is_identity = false;
            batch.sel.count = 0;
            return true;
        }
        uint32_t code = static_cast<uint32_t>(target_code);
        for (uint16_t i = 0; i < n; ++i) {
            uint16_t r = batch.sel.row_at(i);
            if (col.validity.is_valid(r) && col.dict_codes[r] == code) {
                batch.sel.idx[out_n++] = r;
            }
        }
    } else {
        for (uint16_t i = 0; i < n; ++i) {
            uint16_t r = batch.sel.row_at(i);
            if (col.validity.is_valid(r) &&
                (target_code < 0 || col.dict_codes[r] != static_cast<uint32_t>(target_code))) {
                batch.sel.idx[out_n++] = r;
            }
        }
    }
    batch.sel.is_identity = false;
    batch.sel.count = out_n;
    return true;
}

// Fast-path for simple dense numeric comparison: col <op> literal
bool try_numeric_cmp_fastpath(const ExprPtr& pred, VectorBatch& batch) {
    if (!pred || pred->kind != Expr::Kind::CMP) return false;
    const Expr* col_e = nullptr;
    const Expr* lit_e = nullptr;
    CmpOp op = pred->cmp_op;
    if (pred->left->kind == Expr::Kind::COLUMN_REF && pred->right->kind == Expr::Kind::LITERAL) {
        col_e = pred->left.get();
        lit_e = pred->right.get();
    } else if (pred->right->kind == Expr::Kind::COLUMN_REF && pred->left->kind == Expr::Kind::LITERAL) {
        col_e = pred->right.get();
        lit_e = pred->left.get();
        switch (op) {
            case CmpOp::LT: op = CmpOp::GT; break;
            case CmpOp::LE: op = CmpOp::GE; break;
            case CmpOp::GT: op = CmpOp::LT; break;
            case CmpOp::GE: op = CmpOp::LE; break;
            default: break;
        }
    } else {
        return false;
    }
    if (col_e->bound_col_idx < 0 || lit_e->literal.is_null) return false;
    const auto& col = batch.columns[static_cast<size_t>(col_e->bound_col_idx)];

    if ((col.type == ColumnType::INT64 || col.type == ColumnType::TIMESTAMP_NS) &&
        (lit_e->literal.type == ColumnType::INT64 || lit_e->literal.type == ColumnType::TIMESTAMP_NS) &&
        !col.is_dict_encoded) {
        int64_t rhs = lit_e->literal.i64;
        uint16_t n = batch.sel.count;
        uint16_t out_n = 0;
        const int64_t* data = col.i64_data.data();

        auto run_cmp = [&](auto fn) {
            if (col.validity.all_valid && batch.sel.is_identity) {
                for (uint16_t r = 0; r < n; ++r) {
                    if (fn(data[r], rhs)) batch.sel.idx[out_n++] = r;
                }
            } else {
                for (uint16_t i = 0; i < n; ++i) {
                    uint16_t r = batch.sel.row_at(i);
                    if (col.validity.is_valid(r) && fn(data[r], rhs)) batch.sel.idx[out_n++] = r;
                }
            }
        };

        switch (op) {
            case CmpOp::EQ: run_cmp([](int64_t a, int64_t b) { return a == b; }); break;
            case CmpOp::NE: run_cmp([](int64_t a, int64_t b) { return a != b; }); break;
            case CmpOp::LT: run_cmp([](int64_t a, int64_t b) { return a < b; }); break;
            case CmpOp::LE: run_cmp([](int64_t a, int64_t b) { return a <= b; }); break;
            case CmpOp::GT: run_cmp([](int64_t a, int64_t b) { return a > b; }); break;
            case CmpOp::GE: run_cmp([](int64_t a, int64_t b) { return a >= b; }); break;
        }
        batch.sel.is_identity = false;
        batch.sel.count = out_n;
        return true;
    }
    return false;
}

}  // namespace

void FilterOperator::eval_expr(const ExprPtr& expr, const VectorBatch& batch, ColumnVector& out) {
    uint16_t n = batch.sel.count;
    out.type = expr->bound_type;
    out.reset(std::max<uint16_t>(n, 1));

    if (n == 0) return;

    switch (expr->kind) {
        case Expr::Kind::COLUMN_REF: {
            const auto& src = batch.columns[static_cast<size_t>(expr->bound_col_idx)];
            out.type = src.type;
            out.reset(n);
            for (uint16_t i = 0; i < n; ++i) {
                uint16_t r = batch.sel.row_at(i);
                if (!src.validity.is_valid(r)) {
                    out.validity.set_null(i);
                    if (out.type == ColumnType::STRING) out.str_data.append("");
                    continue;
                }
                switch (out.type) {
                    case ColumnType::INT64:
                    case ColumnType::TIMESTAMP_NS:
                        out.i64_data[i] = src.get_i64(r);
                        break;
                    case ColumnType::FLOAT64:
                        out.f64_data[i] = src.f64_data[r];
                        break;
                    case ColumnType::BOOL:
                        out.bool_data[i] = src.bool_data[r];
                        break;
                    case ColumnType::STRING:
                        out.str_data.append(src.get_string(r));
                        break;
                }
            }
            return;
        }
        case Expr::Kind::LITERAL: {
            out.type = expr->literal.type;
            out.reset(n);
            if (expr->literal.is_null) {
                for (uint16_t i = 0; i < n; ++i) {
                    out.validity.set_null(i);
                    if (out.type == ColumnType::STRING) out.str_data.append("");
                }
                return;
            }
            switch (out.type) {
                case ColumnType::INT64:
                case ColumnType::TIMESTAMP_NS:
                    std::fill_n(out.i64_data.data(), n, expr->literal.i64);
                    break;
                case ColumnType::FLOAT64:
                    std::fill_n(out.f64_data.data(), n, expr->literal.f64);
                    break;
                case ColumnType::BOOL:
                    std::fill_n(out.bool_data.data(), n, expr->literal.b ? 1 : 0);
                    break;
                case ColumnType::STRING:
                    out.str_data.reserve(n, n * expr->literal.str.size());
                    for (uint16_t i = 0; i < n; ++i) out.str_data.append(expr->literal.str);
                    break;
            }
            return;
        }
        case Expr::Kind::TIME_BUCKET: {
            ColumnVector ts_vec;
            eval_expr(expr->child, batch, ts_vec);
            out.type = ColumnType::TIMESTAMP_NS;
            out.reset(n);
            int64_t interval = expr->bucket_interval_ns;
            for (uint16_t i = 0; i < n; ++i) {
                if (ts_vec.validity.is_null(i)) {
                    out.validity.set_null(i);
                } else {
                    out.i64_data[i] = time_bucket_ns(ts_vec.i64_data[i], interval);
                }
            }
            return;
        }
        case Expr::Kind::UNARY_NEG: {
            ColumnVector ch;
            eval_expr(expr->child, batch, ch);
            out.type = ch.type;
            out.reset(n);
            for (uint16_t i = 0; i < n; ++i) {
                if (ch.validity.is_null(i)) {
                    out.validity.set_null(i);
                } else if (ch.type == ColumnType::FLOAT64) {
                    out.f64_data[i] = -ch.f64_data[i];
                } else {
                    out.i64_data[i] = -ch.i64_data[i];
                }
            }
            return;
        }
        case Expr::Kind::ARITH: {
            ColumnVector lv, rv;
            eval_expr(expr->left, batch, lv);
            eval_expr(expr->right, batch, rv);
            bool use_float = (expr->arith_op == ArithOp::DIV) ||
                             (lv.type == ColumnType::FLOAT64) ||
                             (rv.type == ColumnType::FLOAT64);
            ColumnType res_type = ColumnType::INT64;
            if (use_float) {
                res_type = ColumnType::FLOAT64;
            } else if (lv.type == ColumnType::TIMESTAMP_NS && rv.type == ColumnType::TIMESTAMP_NS &&
                       expr->arith_op == ArithOp::SUB) {
                res_type = ColumnType::INT64;
            } else if (lv.type == ColumnType::TIMESTAMP_NS || rv.type == ColumnType::TIMESTAMP_NS) {
                res_type = ColumnType::TIMESTAMP_NS;
            }
            out.type = res_type;
            out.reset(n);

            for (uint16_t i = 0; i < n; ++i) {
                if (lv.validity.is_null(i) || rv.validity.is_null(i)) {
                    out.validity.set_null(i);
                    continue;
                }
                if (use_float) {
                    double a = (lv.type == ColumnType::FLOAT64) ? lv.f64_data[i]
                                                                : static_cast<double>(lv.i64_data[i]);
                    double b = (rv.type == ColumnType::FLOAT64) ? rv.f64_data[i]
                                                                : static_cast<double>(rv.i64_data[i]);
                    double res = 0.0;
                    switch (expr->arith_op) {
                        case ArithOp::ADD: res = a + b; break;
                        case ArithOp::SUB: res = a - b; break;
                        case ArithOp::MUL: res = a * b; break;
                        case ArithOp::DIV:
                            if (b == 0.0) {
                                out.validity.set_null(i);
                                continue;
                            }
                            res = a / b;
                            break;
                    }
                    out.f64_data[i] = res;
                } else {
                    int64_t a = lv.i64_data[i];
                    int64_t b = rv.i64_data[i];
                    int64_t res = 0;
                    switch (expr->arith_op) {
                        case ArithOp::ADD: res = a + b; break;
                        case ArithOp::SUB: res = a - b; break;
                        case ArithOp::MUL: res = a * b; break;
                        case ArithOp::DIV: break;
                    }
                    out.i64_data[i] = res;
                }
            }
            return;
        }
        case Expr::Kind::IS_NULL: {
            ColumnVector ch;
            eval_expr(expr->child, batch, ch);
            out.type = ColumnType::BOOL;
            out.reset(n);
            for (uint16_t i = 0; i < n; ++i) {
                bool is_n = ch.validity.is_null(i);
                out.bool_data[i] = (expr->is_not_null ? !is_n : is_n) ? 1 : 0;
            }
            return;
        }
        case Expr::Kind::NOT: {
            ColumnVector ch;
            eval_expr(expr->child, batch, ch);
            out.type = ColumnType::BOOL;
            out.reset(n);
            for (uint16_t i = 0; i < n; ++i) {
                if (ch.validity.is_null(i)) {
                    out.validity.set_null(i);
                } else {
                    out.bool_data[i] = (ch.bool_data[i] == 0) ? 1 : 0;
                }
            }
            return;
        }
        case Expr::Kind::CMP: {
            ColumnVector lv, rv;
            eval_expr(expr->left, batch, lv);
            eval_expr(expr->right, batch, rv);
            out.type = ColumnType::BOOL;
            out.reset(n);
            for (uint16_t i = 0; i < n; ++i) {
                if (lv.validity.is_null(i) || rv.validity.is_null(i)) {
                    out.validity.set_null(i);
                } else {
                    out.bool_data[i] = eval_cmp_vals(expr->cmp_op, lv.get_value(i), rv.get_value(i)) ? 1 : 0;
                }
            }
            return;
        }
        case Expr::Kind::BETWEEN: {
            ColumnVector tv, lov, hiv;
            eval_expr(expr->child, batch, tv);
            eval_expr(expr->low, batch, lov);
            eval_expr(expr->high, batch, hiv);
            out.type = ColumnType::BOOL;
            out.reset(n);
            for (uint16_t i = 0; i < n; ++i) {
                if (tv.validity.is_null(i) || lov.validity.is_null(i) || hiv.validity.is_null(i)) {
                    out.validity.set_null(i);
                } else {
                    Value v = tv.get_value(i);
                    bool ok = eval_cmp_vals(CmpOp::GE, v, lov.get_value(i)) &&
                              eval_cmp_vals(CmpOp::LE, v, hiv.get_value(i));
                    out.bool_data[i] = ok ? 1 : 0;
                }
            }
            return;
        }
        case Expr::Kind::IN_LIST: {
            ColumnVector tv;
            eval_expr(expr->child, batch, tv);
            out.type = ColumnType::BOOL;
            out.reset(n);
            for (uint16_t i = 0; i < n; ++i) {
                if (tv.validity.is_null(i)) {
                    out.validity.set_null(i);
                    continue;
                }
                Value v = tv.get_value(i);
                bool matched = false;
                bool saw_null = false;
                for (const auto& item : expr->in_values) {
                    if (item.is_null) {
                        saw_null = true;
                        continue;
                    }
                    if (eval_cmp_vals(CmpOp::EQ, v, item)) {
                        matched = true;
                        break;
                    }
                }
                if (matched) {
                    out.bool_data[i] = 1;
                } else if (saw_null) {
                    out.validity.set_null(i);
                } else {
                    out.bool_data[i] = 0;
                }
            }
            return;
        }
        case Expr::Kind::LOGIC: {
            ColumnVector lv, rv;
            eval_expr(expr->left, batch, lv);
            eval_expr(expr->right, batch, rv);
            out.type = ColumnType::BOOL;
            out.reset(n);
            for (uint16_t i = 0; i < n; ++i) {
                bool l_null = lv.validity.is_null(i);
                bool r_null = rv.validity.is_null(i);
                bool l_val = !l_null && (lv.bool_data[i] != 0);
                bool r_val = !r_null && (rv.bool_data[i] != 0);
                if (expr->logic_op == LogicOp::AND) {
                    if ((!l_null && !l_val) || (!r_null && !r_val)) {
                        out.bool_data[i] = 0;
                    } else if (l_null || r_null) {
                        out.validity.set_null(i);
                    } else {
                        out.bool_data[i] = 1;
                    }
                } else {
                    if ((!l_null && l_val) || (!r_null && r_val)) {
                        out.bool_data[i] = 1;
                    } else if (l_null || r_null) {
                        out.validity.set_null(i);
                    } else {
                        out.bool_data[i] = 0;
                    }
                }
            }
            return;
        }
        case Expr::Kind::AGG:
        case Expr::Kind::WINDOW:
            throw std::logic_error("AGG/WINDOW cannot be evaluated inside FilterOperator");
    }
}

void FilterOperator::apply(const ExprPtr& predicate, VectorBatch& batch) {
    if (!predicate || batch.sel.count == 0) return;

    // Split top-level AND conjunctions iteratively for short-circuiting.
    if (predicate->kind == Expr::Kind::LOGIC && predicate->logic_op == LogicOp::AND) {
        apply(predicate->left, batch);
        if (batch.sel.count > 0) {
            apply(predicate->right, batch);
        }
        return;
    }

    if (try_dict_eq_fastpath(predicate, batch)) return;
    if (try_numeric_cmp_fastpath(predicate, batch)) return;

    ColumnVector res;
    eval_expr(predicate, batch, res);
    uint16_t n = batch.sel.count;
    uint16_t out_n = 0;
    for (uint16_t i = 0; i < n; ++i) {
        if (res.validity.is_valid(i) && res.bool_data[i] != 0) {
            batch.sel.idx[out_n++] = batch.sel.row_at(i);
        }
    }
    batch.sel.is_identity = false;
    batch.sel.count = out_n;
}

}  // namespace chronovec
