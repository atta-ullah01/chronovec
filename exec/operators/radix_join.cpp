#include "exec/operators/radix_join.hpp"

#include <algorithm>
#include <cstring>
#include <string>
#include <unordered_map>

namespace chronovec {

namespace {

struct FlatRows {
    std::vector<const VectorBatch*> batches;
    std::vector<std::pair<uint32_t, uint16_t>> row_refs;  // (batch_idx, row_in_batch)
};

FlatRows flatten_refs(const MaterializedTable& tbl) {
    FlatRows flat;
    flat.batches.reserve(tbl.batches.size());
    for (size_t b = 0; b < tbl.batches.size(); ++b) {
        const auto& batch = tbl.batches[b];
        flat.batches.push_back(&batch);
        for (uint16_t i = 0; i < batch.sel.count; ++i) {
            flat.row_refs.emplace_back(static_cast<uint32_t>(b), batch.sel.row_at(i));
        }
    }
    return flat;
}

bool encode_join_key(const VectorBatch& batch, uint16_t row,
                     const std::vector<uint16_t>& key_cols, std::string& out_key) {
    out_key.clear();
    for (uint16_t col_idx : key_cols) {
        const auto& col = batch.columns[col_idx];
        if (col.validity.is_null(row)) return false;  // SQL NULL != NULL in equi-join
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

uint64_t hash_key_bytes(std::string_view sv) noexcept {
    uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : sv) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    return h;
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

MaterializedTable GraceRadixHashJoin::execute(
    const MaterializedTable& left, const MaterializedTable& right,
    const std::vector<std::pair<uint16_t, uint16_t>>& key_pairs, bool is_left_join,
    const TableSchema& out_schema, MorselPool& pool) {
    MaterializedTable result;
    result.schema = out_schema;

    FlatRows flat_left = flatten_refs(left);
    FlatRows flat_right = flatten_refs(right);
    if (flat_left.row_refs.empty()) return result;

    std::vector<uint16_t> left_key_cols, right_key_cols;
    left_key_cols.reserve(key_pairs.size());
    right_key_cols.reserve(key_pairs.size());
    for (const auto& [lk, rk] : key_pairs) {
        left_key_cols.push_back(lk);
        right_key_cols.push_back(rk);
    }

    struct PartItem {
        uint32_t row_idx = 0;
        uint64_t hash = 0;
        std::string key;
    };

    std::vector<std::vector<PartItem>> build_parts(NUM_PARTITIONS);
    std::vector<std::vector<PartItem>> probe_parts(NUM_PARTITIONS);
    std::vector<uint32_t> null_left_rows;

    std::string tmp_key;
    for (uint32_t i = 0; i < flat_right.row_refs.size(); ++i) {
        auto [b, r] = flat_right.row_refs[i];
        if (!encode_join_key(*flat_right.batches[b], r, right_key_cols, tmp_key)) {
            continue;
        }
        uint64_t h = hash_key_bytes(tmp_key);
        size_t p = static_cast<size_t>(h) & (NUM_PARTITIONS - 1);
        build_parts[p].push_back(PartItem{i, h, tmp_key});
    }

    for (uint32_t i = 0; i < flat_left.row_refs.size(); ++i) {
        auto [b, r] = flat_left.row_refs[i];
        if (!encode_join_key(*flat_left.batches[b], r, left_key_cols, tmp_key)) {
            if (is_left_join) null_left_rows.push_back(i);
            continue;
        }
        uint64_t h = hash_key_bytes(tmp_key);
        size_t p = static_cast<size_t>(h) & (NUM_PARTITIONS - 1);
        probe_parts[p].push_back(PartItem{i, h, tmp_key});
    }

    // Output pairs per partition: (left_row_idx, right_row_idx or -1 for unmatched LEFT JOIN).
    std::vector<std::vector<std::pair<uint32_t, int64_t>>> part_matches(NUM_PARTITIONS);

    pool.parallel_for(NUM_PARTITIONS, [&](size_t /*worker_id*/, size_t p) {
        const auto& probes = probe_parts[p];
        if (probes.empty()) return;
        const auto& builds = build_parts[p];
        auto& matches = part_matches[p];

        if (builds.empty()) {
            if (is_left_join) {
                matches.reserve(probes.size());
                for (const auto& pr : probes) matches.emplace_back(pr.row_idx, -1);
            }
            return;
        }

        // Build cache-resident hash map for this partition.
        std::unordered_map<std::string_view, std::vector<uint32_t>> ht;
        ht.reserve(builds.size() * 2);
        for (const auto& bitem : builds) {
            ht[bitem.key].push_back(bitem.row_idx);
        }

        for (const auto& pr : probes) {
            auto it = ht.find(pr.key);
            if (it == ht.end()) {
                if (is_left_join) matches.emplace_back(pr.row_idx, -1);
            } else {
                for (uint32_t r_idx : it->second) {
                    matches.emplace_back(pr.row_idx, static_cast<int64_t>(r_idx));
                }
            }
        }
    });

    size_t left_ncols = left.schema.columns.size();
    size_t right_ncols = right.schema.columns.size();

    auto emit_pairs = [&](const std::vector<std::pair<uint32_t, int64_t>>& pairs) {
        size_t pos = 0;
        while (pos < pairs.size()) {
            uint16_t take = static_cast<uint16_t>(std::min<size_t>(VECTOR_SIZE, pairs.size() - pos));
            VectorBatch batch(out_schema);
            batch.raw_count = take;
            batch.sel.set_identity(take);

            for (uint16_t i = 0; i < take; ++i) {
                uint32_t l_idx = pairs[pos + i].first;
                int64_t r_idx = pairs[pos + i].second;
                auto [lb, lr] = flat_left.row_refs[l_idx];
                const auto* lbatch = flat_left.batches[lb];
                for (size_t c = 0; c < left_ncols; ++c) {
                    copy_cell(lbatch->columns[c], lr, batch.columns[c], i);
                }
                if (r_idx < 0) {
                    for (size_t c = 0; c < right_ncols; ++c) {
                        set_cell_null(batch.columns[left_ncols + c], i);
                    }
                } else {
                    auto [rb, rr] = flat_right.row_refs[static_cast<size_t>(r_idx)];
                    const auto* rbatch = flat_right.batches[rb];
                    for (size_t c = 0; c < right_ncols; ++c) {
                        copy_cell(rbatch->columns[c], rr, batch.columns[left_ncols + c], i);
                    }
                }
            }
            result.batches.push_back(std::move(batch));
            pos += take;
        }
    };

    for (size_t p = 0; p < NUM_PARTITIONS; ++p) {
        if (!part_matches[p].empty()) emit_pairs(part_matches[p]);
    }
    if (!null_left_rows.empty()) {
        std::vector<std::pair<uint32_t, int64_t>> null_pairs;
        null_pairs.reserve(null_left_rows.size());
        for (uint32_t lr : null_left_rows) null_pairs.emplace_back(lr, -1);
        emit_pairs(null_pairs);
    }

    return result;
}

}  // namespace chronovec
