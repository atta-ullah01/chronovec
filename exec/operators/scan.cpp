#include "exec/operators/scan.hpp"

#include <stdexcept>

namespace chronovec {

namespace {

ZoneMap::CmpOp to_zm_op(CmpOp op) noexcept {
    switch (op) {
        case CmpOp::EQ: return ZoneMap::CmpOp::EQ;
        case CmpOp::NE: return ZoneMap::CmpOp::NE;
        case CmpOp::LT: return ZoneMap::CmpOp::LT;
        case CmpOp::LE: return ZoneMap::CmpOp::LE;
        case CmpOp::GT: return ZoneMap::CmpOp::GT;
        case CmpOp::GE: return ZoneMap::CmpOp::GE;
    }
    return ZoneMap::CmpOp::EQ;
}

CmpOp flip_op(CmpOp op) noexcept {
    switch (op) {
        case CmpOp::EQ: return CmpOp::EQ;
        case CmpOp::NE: return CmpOp::NE;
        case CmpOp::LT: return CmpOp::GT;
        case CmpOp::LE: return CmpOp::GE;
        case CmpOp::GT: return CmpOp::LT;
        case CmpOp::GE: return CmpOp::LE;
    }
    return op;
}

bool coerce_lit_for_column(ColumnType col_type, const Value& raw, Value& out) {
    if (raw.is_null) {
        out = Value::make_null(col_type);
        return true;
    }
    out = raw;
    if (col_type == ColumnType::INT64 || col_type == ColumnType::TIMESTAMP_NS) {
        if (raw.type == ColumnType::INT64 || raw.type == ColumnType::TIMESTAMP_NS) {
            out.type = col_type;
            return true;
        }
        return false;
    }
    if (col_type == ColumnType::FLOAT64) {
        if (raw.type == ColumnType::FLOAT64) return true;
        if (raw.type == ColumnType::INT64 || raw.type == ColumnType::TIMESTAMP_NS) {
            out = Value::make_f64(static_cast<double>(raw.i64));
            return true;
        }
        return false;
    }
    if (col_type == ColumnType::BOOL) {
        return raw.type == ColumnType::BOOL;
    }
    if (col_type == ColumnType::STRING) {
        return raw.type == ColumnType::STRING;
    }
    return false;
}

}  // namespace

TableScanOperator::TableScanOperator(std::filesystem::path db_dir, TableMetadata table,
                                     std::vector<uint16_t> projected_cols, ExprPtr zonemap_filter)
    : table_(std::move(table)),
      projected_cols_(std::move(projected_cols)),
      zonemap_filter_(std::move(zonemap_filter)) {
    for (uint16_t idx : projected_cols_) {
        if (idx >= table_.schema.columns.size()) {
            throw std::out_of_range("Projected column index out of range");
        }
        out_schema_.columns.push_back(table_.schema.columns[idx]);
    }

    readers_.reserve(table_.segments.size());
    for (size_t s = 0; s < table_.segments.size(); ++s) {
        auto seg_path = db_dir / "tables" / table_.name / table_.segments[s].filename;
        auto reader = std::make_unique<CvecReader>(seg_path);
        uint32_t num_rgs = reader->num_row_groups();
        for (uint32_t rg = 0; rg < num_rgs; ++rg) {
            morsels_.push_back(MorselRef{s, rg});
        }
        readers_.push_back(std::move(reader));
    }
}

bool TableScanOperator::is_column_sorted(uint16_t table_col_idx) const noexcept {
    if (readers_.empty()) return false;
    // Check single-segment sortedness via ZoneMap metadata, and multi-segment monotonic non-overlap.
    int64_t prev_max = 0;
    bool has_prev = false;
    for (const auto& r : readers_) {
        for (uint32_t rg = 0; rg < r->num_row_groups(); ++rg) {
            const auto& zm = r->row_group(rg).chunks.at(table_col_idx).zonemap;
            if (!zm.is_sorted || zm.null_count > 0) return false;
            if (zm.type != ColumnType::INT64 && zm.type != ColumnType::TIMESTAMP_NS) return false;
            if (has_prev && zm.has_non_null && zm.min_i64() < prev_max) return false;
            if (zm.has_non_null) {
                prev_max = zm.max_i64();
                has_prev = true;
            }
        }
    }
    return true;
}

bool TableScanOperator::can_prune_row_group(const RowGroupMeta& rg, const ExprPtr& filter,
                                            uint64_t& chunks_skipped_out) {
    if (!filter) return false;
    switch (filter->kind) {
        case Expr::Kind::LOGIC: {
            if (filter->logic_op == LogicOp::AND) {
                if (can_prune_row_group(rg, filter->left, chunks_skipped_out)) return true;
                return can_prune_row_group(rg, filter->right, chunks_skipped_out);
            } else {
                uint64_t s1 = 0, s2 = 0;
                bool p1 = can_prune_row_group(rg, filter->left, s1);
                bool p2 = can_prune_row_group(rg, filter->right, s2);
                if (p1 && p2) {
                    chunks_skipped_out += std::max(s1, s2);
                    return true;
                }
                return false;
            }
        }
        case Expr::Kind::CMP: {
            const Expr* col_e = nullptr;
            const Expr* lit_e = nullptr;
            CmpOp op = filter->cmp_op;
            if (filter->left && filter->right &&
                filter->left->kind == Expr::Kind::COLUMN_REF &&
                filter->right->kind == Expr::Kind::LITERAL) {
                col_e = filter->left.get();
                lit_e = filter->right.get();
            } else if (filter->left && filter->right &&
                       filter->left->kind == Expr::Kind::LITERAL &&
                       filter->right->kind == Expr::Kind::COLUMN_REF) {
                col_e = filter->right.get();
                lit_e = filter->left.get();
                op = flip_op(op);
            }
            if (!col_e || !lit_e || col_e->bound_col_idx < 0 ||
                static_cast<size_t>(col_e->bound_col_idx) >= rg.chunks.size()) {
                return false;
            }
            const auto& zm = rg.chunks[static_cast<size_t>(col_e->bound_col_idx)].zonemap;
            Value coerced;
            if (!coerce_lit_for_column(zm.type, lit_e->literal, coerced)) return false;
            if (zm.can_prune(to_zm_op(op), coerced)) {
                ++chunks_skipped_out;
                return true;
            }
            return false;
        }
        case Expr::Kind::BETWEEN: {
            if (!filter->child || filter->child->kind != Expr::Kind::COLUMN_REF ||
                !filter->low || filter->low->kind != Expr::Kind::LITERAL ||
                !filter->high || filter->high->kind != Expr::Kind::LITERAL) {
                return false;
            }
            int32_t cidx = filter->child->bound_col_idx;
            if (cidx < 0 || static_cast<size_t>(cidx) >= rg.chunks.size()) return false;
            const auto& zm = rg.chunks[static_cast<size_t>(cidx)].zonemap;
            Value lo, hi;
            if (!coerce_lit_for_column(zm.type, filter->low->literal, lo) ||
                !coerce_lit_for_column(zm.type, filter->high->literal, hi)) {
                return false;
            }
            if (zm.can_prune(ZoneMap::CmpOp::GE, lo) || zm.can_prune(ZoneMap::CmpOp::LE, hi)) {
                ++chunks_skipped_out;
                return true;
            }
            return false;
        }
        case Expr::Kind::IN_LIST: {
            if (!filter->child || filter->child->kind != Expr::Kind::COLUMN_REF ||
                filter->in_values.empty()) {
                return false;
            }
            int32_t cidx = filter->child->bound_col_idx;
            if (cidx < 0 || static_cast<size_t>(cidx) >= rg.chunks.size()) return false;
            const auto& zm = rg.chunks[static_cast<size_t>(cidx)].zonemap;
            for (const auto& raw : filter->in_values) {
                Value coerced;
                if (!coerce_lit_for_column(zm.type, raw, coerced)) return false;
                if (!zm.can_prune(ZoneMap::CmpOp::EQ, coerced)) return false;
            }
            ++chunks_skipped_out;
            return true;
        }
        case Expr::Kind::IS_NULL: {
            if (!filter->child || filter->child->kind != Expr::Kind::COLUMN_REF) return false;
            int32_t cidx = filter->child->bound_col_idx;
            if (cidx < 0 || static_cast<size_t>(cidx) >= rg.chunks.size()) return false;
            const auto& zm = rg.chunks[static_cast<size_t>(cidx)].zonemap;
            if (filter->is_not_null && zm.null_count == zm.row_count) {
                ++chunks_skipped_out;
                return true;
            }
            if (!filter->is_not_null && zm.null_count == 0) {
                ++chunks_skipped_out;
                return true;
            }
            return false;
        }
        default:
            return false;
    }
}

}  // namespace chronovec
