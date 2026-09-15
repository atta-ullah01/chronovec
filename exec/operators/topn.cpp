#include "exec/operators/topn.hpp"

#include <algorithm>
#include <queue>

namespace chronovec {

namespace {

struct RowPtr {
    uint32_t batch_idx = 0;
    uint16_t row_idx = 0;
};

int compare_cells(const ColumnVector& ca, uint16_t ra, const ColumnVector& cb, uint16_t rb) {
    bool na = ca.validity.is_null(ra);
    bool nb = cb.validity.is_null(rb);
    if (na && nb) return 0;
    if (na) return 1;   // NULLS LAST
    if (nb) return -1;

    switch (ca.type) {
        case ColumnType::INT64:
        case ColumnType::TIMESTAMP_NS: {
            int64_t va = ca.get_i64(ra);
            int64_t vb = cb.get_i64(rb);
            return (va < vb) ? -1 : (va > vb ? 1 : 0);
        }
        case ColumnType::FLOAT64: {
            double va = ca.f64_data[ra];
            double vb = cb.f64_data[rb];
            return (va < vb) ? -1 : (va > vb ? 1 : 0);
        }
        case ColumnType::BOOL: {
            uint8_t va = ca.bool_data[ra];
            uint8_t vb = cb.bool_data[rb];
            return (va < vb) ? -1 : (va > vb ? 1 : 0);
        }
        case ColumnType::STRING: {
            std::string_view va = ca.get_string(ra);
            std::string_view vb = cb.get_string(rb);
            return (va < vb) ? -1 : (va > vb ? 1 : 0);
        }
    }
    return 0;
}

}  // namespace

MaterializedTable TopNSortOperator::execute(const MaterializedTable& input,
                                           const std::vector<SortKey>& keys, int64_t limit) {
    MaterializedTable out;
    out.schema = input.schema;
    if (limit == 0) return out;

    std::vector<RowPtr> rows;
    rows.reserve(input.total_rows());
    for (uint32_t b = 0; b < input.batches.size(); ++b) {
        const auto& batch = input.batches[b];
        for (uint16_t i = 0; i < batch.sel.count; ++i) {
            rows.push_back(RowPtr{b, batch.sel.row_at(i)});
        }
    }
    if (rows.empty()) return out;

    // If no ORDER BY keys, just apply LIMIT slice.
    if (keys.empty()) {
        size_t take_total = (limit > 0 && static_cast<size_t>(limit) < rows.size())
                                ? static_cast<size_t>(limit)
                                : rows.size();
        rows.resize(take_total);
    } else {
        auto row_before = [&](const RowPtr& a, const RowPtr& b) -> bool {
            const auto& ba = input.batches[a.batch_idx];
            const auto& bb = input.batches[b.batch_idx];
            for (const auto& k : keys) {
                const auto& ca = ba.columns[k.col_idx];
                const auto& cb = bb.columns[k.col_idx];
                bool na = ca.validity.is_null(a.row_idx);
                bool nb = cb.validity.is_null(b.row_idx);
                if (na && nb) continue;
                if (na) return false;  // NULLS LAST regardless of ASC/DESC
                if (nb) return true;
                int cmp = compare_cells(ca, a.row_idx, cb, b.row_idx);
                if (cmp != 0) return k.desc ? (cmp > 0) : (cmp < 0);
            }
            return (a.batch_idx != b.batch_idx) ? (a.batch_idx < b.batch_idx)
                                                : (a.row_idx < b.row_idx);
        };

        if (limit > 0 && static_cast<size_t>(limit) < rows.size()) {
            // Bounded max-heap for top-k.
            size_t k = static_cast<size_t>(limit);
            std::priority_queue<RowPtr, std::vector<RowPtr>, decltype(row_before)> pq(row_before);
            for (const auto& r : rows) {
                if (pq.size() < k) {
                    pq.push(r);
                } else if (row_before(r, pq.top())) {
                    pq.pop();
                    pq.push(r);
                }
            }
            rows.resize(pq.size());
            for (size_t i = pq.size(); i > 0; --i) {
                rows[i - 1] = pq.top();
                pq.pop();
            }
        } else {
            std::stable_sort(rows.begin(), rows.end(), row_before);
        }
    }

    size_t ncols = input.schema.columns.size();
    size_t pos = 0;
    while (pos < rows.size()) {
        uint16_t take = static_cast<uint16_t>(std::min<size_t>(VECTOR_SIZE, rows.size() - pos));
        VectorBatch batch(out.schema);
        batch.raw_count = take;
        batch.sel.set_identity(take);

        for (uint16_t i = 0; i < take; ++i) {
            const auto& rp = rows[pos + i];
            const auto& src_b = input.batches[rp.batch_idx];
            for (size_t c = 0; c < ncols; ++c) {
                const auto& sc = src_b.columns[c];
                auto& dc = batch.columns[c];
                if (!sc.validity.is_valid(rp.row_idx)) {
                    dc.validity.set_null(i);
                    if (dc.type == ColumnType::STRING) dc.str_data.append("");
                    continue;
                }
                switch (dc.type) {
                    case ColumnType::INT64:
                    case ColumnType::TIMESTAMP_NS:
                        dc.i64_data[i] = sc.get_i64(rp.row_idx);
                        break;
                    case ColumnType::FLOAT64:
                        dc.f64_data[i] = sc.f64_data[rp.row_idx];
                        break;
                    case ColumnType::BOOL:
                        dc.bool_data[i] = sc.bool_data[rp.row_idx];
                        break;
                    case ColumnType::STRING:
                        dc.str_data.append(sc.get_string(rp.row_idx));
                        break;
                }
            }
        }
        out.batches.push_back(std::move(batch));
        pos += take;
    }

    return out;
}

}  // namespace chronovec
