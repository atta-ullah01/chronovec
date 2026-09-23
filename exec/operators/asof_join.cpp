#include "exec/operators/asof_join.hpp"

#include <algorithm>
#include <cmath>
#include <string>
#include <unordered_map>

namespace chronovec {

namespace {

struct RowRef {
    uint32_t batch_idx = 0;
    uint16_t row_idx = 0;
    int64_t ts = 0;
    bool ts_valid = false;
};

std::vector<RowRef> extract_rows(const MaterializedTable& tbl, uint16_t ts_col) {
    std::vector<RowRef> rows;
    rows.reserve(tbl.total_rows());
    for (uint32_t b = 0; b < tbl.batches.size(); ++b) {
        const auto& batch = tbl.batches[b];
        const auto& tsc = batch.columns[ts_col];
        for (uint16_t i = 0; i < batch.sel.count; ++i) {
            uint16_t r = batch.sel.row_at(i);
            bool valid = tsc.validity.is_valid(r);
            int64_t ts = valid ? tsc.get_i64(r) : 0;
            rows.push_back(RowRef{b, r, ts, valid});
        }
    }
    return rows;
}

bool encode_eq_key(const VectorBatch& batch, uint16_t row,
                   const std::vector<uint16_t>& key_cols, std::string& out_key) {
    out_key.clear();
    for (uint16_t col_idx : key_cols) {
        const auto& col = batch.columns[col_idx];
        if (col.validity.is_null(row)) return false;
        switch (col.type) {
            case ColumnType::INT64:
            case ColumnType::TIMESTAMP_NS: {
                int64_t v = col.get_i64(row);
                out_key.append(reinterpret_cast<const char*>(&v), sizeof(v));
                break;
            }
            case ColumnType::FLOAT64: {
                double v = col.f64_data[row];
                if (v == 0.0) v = 0.0;
                out_key.append(reinterpret_cast<const char*>(&v), sizeof(v));
                break;
            }
            case ColumnType::BOOL: {
                uint8_t v = col.bool_data[row] ? 1 : 0;
                out_key.push_back(static_cast<char>(v));
                break;
            }
            case ColumnType::STRING: {
                std::string_view sv = col.get_string(row);
                uint32_t len = static_cast<uint32_t>(sv.size());
                out_key.append(reinterpret_cast<const char*>(&len), sizeof(len));
                out_key.append(sv.data(), sv.size());
                break;
            }
        }
    }
    return true;
}

void copy_cell(const ColumnVector& src, uint16_t sr, ColumnVector& dst, uint16_t dr) {
    if (!src.validity.is_valid(sr)) {
        dst.validity.set_null(dr);
        if (dst.type == ColumnType::STRING) dst.str_data.append("");
        return;
    }
    switch (dst.type) {
        case ColumnType::INT64:
        case ColumnType::TIMESTAMP_NS:
            dst.i64_data[dr] = src.get_i64(sr);
            break;
        case ColumnType::FLOAT64:
            dst.f64_data[dr] = src.f64_data[sr];
            break;
        case ColumnType::BOOL:
            dst.bool_data[dr] = src.bool_data[sr];
            break;
        case ColumnType::STRING:
            dst.str_data.append(src.get_string(sr));
            break;
    }
}

void set_cell_null(ColumnVector& dst, uint16_t dr) {
    dst.validity.set_null(dr);
    if (dst.type == ColumnType::STRING) dst.str_data.append("");
}

}  // namespace

MaterializedTable AsofJoinOperator::execute(
    const MaterializedTable& left, const MaterializedTable& right,
    const std::vector<std::pair<uint16_t, uint16_t>>& eq_keys, uint16_t left_ts_col,
    uint16_t right_ts_col, CmpOp asof_op, int64_t within_ns, bool is_left_join,
    bool left_sorted_hint, bool right_sorted_hint, const TableSchema& out_schema,
    MorselPool& pool) {
    MaterializedTable result;
    result.schema = out_schema;

    auto left_rows = extract_rows(left, left_ts_col);
    auto right_rows = extract_rows(right, right_ts_col);
    if (left_rows.empty()) return result;

    std::vector<uint16_t> lkeys, rkeys;
    for (const auto& [lk, rk] : eq_keys) {
        lkeys.push_back(lk);
        rkeys.push_back(rk);
    }

    struct Group {
        std::vector<uint32_t> left_idxs;
        std::vector<uint32_t> right_idxs;
    };
    std::vector<Group> groups;
    std::unordered_map<std::string, size_t> key_to_group;

    std::string key_buf;
    for (uint32_t i = 0; i < left_rows.size(); ++i) {
        if (!left_rows[i].ts_valid) continue;
        if (!lkeys.empty()) {
            const auto& b = left.batches[left_rows[i].batch_idx];
            if (!encode_eq_key(b, left_rows[i].row_idx, lkeys, key_buf)) continue;
        } else {
            key_buf.clear();
        }
        auto [it, inserted] = key_to_group.emplace(key_buf, groups.size());
        if (inserted) groups.emplace_back();
        groups[it->second].left_idxs.push_back(i);
    }

    for (uint32_t j = 0; j < right_rows.size(); ++j) {
        if (!right_rows[j].ts_valid) continue;
        if (!rkeys.empty()) {
            const auto& b = right.batches[right_rows[j].batch_idx];
            if (!encode_eq_key(b, right_rows[j].row_idx, rkeys, key_buf)) continue;
        } else {
            key_buf.clear();
        }
        auto it = key_to_group.find(key_buf);
        if (it != key_to_group.end()) {
            groups[it->second].right_idxs.push_back(j);
        }
    }

    // Each left row writes to its own slot so partitions run lock-free.
    std::vector<int64_t> matched_right(left_rows.size(), -1);

    pool.parallel_for(groups.size(), [&](size_t /*worker_id*/, size_t gidx) {
        auto& g = groups[gidx];
        if (g.left_idxs.empty() || g.right_idxs.empty()) return;

        auto ensure_sorted = [](std::vector<uint32_t>& idxs, const std::vector<RowRef>& rows,
                                bool hint) {
            if (hint && idxs.size() > 1) {
                bool sorted = true;
                for (size_t k = 1; k < idxs.size(); ++k) {
                    if (rows[idxs[k]].ts < rows[idxs[k - 1]].ts) {
                        sorted = false;
                        break;
                    }
                }
                if (sorted) return;
            }
            std::stable_sort(idxs.begin(), idxs.end(), [&](uint32_t a, uint32_t b) {
                return rows[a].ts < rows[b].ts;
            });
        };

        ensure_sorted(g.left_idxs, left_rows, left_sorted_hint);
        ensure_sorted(g.right_idxs, right_rows, right_sorted_hint);

        const size_t nL = g.left_idxs.size();
        const size_t nR = g.right_idxs.size();

        if (asof_op == CmpOp::GE || asof_op == CmpOp::GT) {
            // Backward match: find latest right row with right.ts <= left.ts (or <).
            size_t j = 0;
            int64_t best_j = -1;
            for (size_t i = 0; i < nL; ++i) {
                uint32_t li = g.left_idxs[i];
                int64_t ts_l = left_rows[li].ts;
                while (j < nR) {
                    int64_t ts_r = right_rows[g.right_idxs[j]].ts;
                    bool ok = (asof_op == CmpOp::GE) ? (ts_r <= ts_l) : (ts_r < ts_l);
                    if (!ok) break;
                    best_j = static_cast<int64_t>(j);
                    ++j;
                }
                if (best_j >= 0) {
                    uint32_t ri = g.right_idxs[static_cast<size_t>(best_j)];
                    int64_t diff = ts_l - right_rows[ri].ts;
                    if (within_ns < 0 || diff <= within_ns) {
                        matched_right[li] = static_cast<int64_t>(ri);
                    }
                }
            }
        } else {
            // Forward match (<= or <): earliest right row with right.ts >= left.ts (or >).
            size_t j = 0;
            for (size_t i = 0; i < nL; ++i) {
                uint32_t li = g.left_idxs[i];
                int64_t ts_l = left_rows[li].ts;
                while (j < nR) {
                    int64_t ts_r = right_rows[g.right_idxs[j]].ts;
                    bool ok = (asof_op == CmpOp::LE) ? (ts_r >= ts_l) : (ts_r > ts_l);
                    if (ok) break;
                    ++j;
                }
                if (j < nR) {
                    uint32_t ri = g.right_idxs[j];
                    int64_t diff = right_rows[ri].ts - ts_l;
                    if (within_ns < 0 || diff <= within_ns) {
                        matched_right[li] = static_cast<int64_t>(ri);
                    }
                }
            }
        }
    });

    size_t left_ncols = left.schema.columns.size();
    size_t right_ncols = right.schema.columns.size();

    std::vector<uint32_t> emit_left;
    emit_left.reserve(left_rows.size());
    for (uint32_t i = 0; i < left_rows.size(); ++i) {
        if (matched_right[i] >= 0 || is_left_join) {
            emit_left.push_back(i);
        }
    }

    size_t pos = 0;
    while (pos < emit_left.size()) {
        uint16_t take = static_cast<uint16_t>(std::min<size_t>(VECTOR_SIZE, emit_left.size() - pos));
        VectorBatch batch(out_schema);
        batch.raw_count = take;
        batch.sel.set_identity(take);
        for (uint16_t i = 0; i < take; ++i) {
            uint32_t li = emit_left[pos + i];
            int64_t ri = matched_right[li];
            const auto& lr = left_rows[li];
            const auto& lbatch = left.batches[lr.batch_idx];
            for (size_t c = 0; c < left_ncols; ++c) {
                copy_cell(lbatch.columns[c], lr.row_idx, batch.columns[c], i);
            }
            if (ri < 0) {
                for (size_t c = 0; c < right_ncols; ++c) {
                    set_cell_null(batch.columns[left_ncols + c], i);
                }
            } else {
                const auto& rr = right_rows[static_cast<size_t>(ri)];
                const auto& rbatch = right.batches[rr.batch_idx];
                for (size_t c = 0; c < right_ncols; ++c) {
                    copy_cell(rbatch.columns[c], rr.row_idx, batch.columns[left_ncols + c], i);
                }
            }
        }
        result.batches.push_back(std::move(batch));
        pos += take;
    }

    return result;
}

}  // namespace chronovec
