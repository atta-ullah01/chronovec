#include "exec/operators/hash_agg.hpp"

#include "exec/operators/filter.hpp"

#include <cmath>
#include <cstring>
#include <stdexcept>

namespace chronovec {

namespace {
constexpr uint32_t EMPTY_SLOT = 0xFFFFFFFFU;
}

WorkerAggTable::WorkerAggTable(std::vector<ExprPtr> group_exprs, std::vector<AggSpec> aggs,
                               std::vector<ColumnType> key_types)
    : group_exprs_(std::move(group_exprs)),
      aggs_(std::move(aggs)),
      key_types_(std::move(key_types)) {
    buckets_.assign(group_exprs_.empty() ? 4 : 256, EMPTY_SLOT);
    scratch_key_cols_.resize(group_exprs_.size());
    scratch_arg_cols_.resize(aggs_.size());
}

uint64_t WorkerAggTable::hash_bytes(std::string_view sv) noexcept {
    // FNV-1a + Murmur3 finalizer for strong avalanche across short and long keys.
    uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : sv) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53ULL;
    h ^= h >> 33;
    return h;
}

void WorkerAggTable::encode_key(const std::vector<ColumnVector>& key_cols, uint16_t row,
                                std::string& out_bytes) {
    out_bytes.clear();
    for (const auto& col : key_cols) {
        if (col.validity.is_null(row)) {
            out_bytes.push_back(0);
            continue;
        }
        out_bytes.push_back(1);
        switch (col.type) {
            case ColumnType::INT64:
            case ColumnType::TIMESTAMP_NS: {
                int64_t v = col.get_i64(row);
                out_bytes.append(reinterpret_cast<const char*>(&v), sizeof(v));
                break;
            }
            case ColumnType::FLOAT64: {
                double v = col.f64_data[row];
                if (v == 0.0) v = 0.0;
                out_bytes.append(reinterpret_cast<const char*>(&v), sizeof(v));
                break;
            }
            case ColumnType::BOOL: {
                uint8_t v = col.bool_data[row] ? 1 : 0;
                out_bytes.push_back(static_cast<char>(v));
                break;
            }
            case ColumnType::STRING: {
                std::string_view sv = col.get_string(row);
                uint32_t len = static_cast<uint32_t>(sv.size());
                out_bytes.append(reinterpret_cast<const char*>(&len), sizeof(len));
                out_bytes.append(sv.data(), sv.size());
                break;
            }
        }
    }
}

void WorkerAggTable::rehash(size_t new_cap) {
    std::vector<uint32_t> new_buckets(new_cap, EMPTY_SLOT);
    size_t mask = new_cap - 1;
    for (uint32_t idx = 0; idx < entries_.size(); ++idx) {
        uint64_t h = hash_bytes(entries_[idx].key_bytes);
        size_t pos = static_cast<size_t>(h) & mask;
        while (new_buckets[pos] != EMPTY_SLOT) {
            pos = (pos + 1) & mask;
        }
        new_buckets[pos] = idx;
    }
    buckets_ = std::move(new_buckets);
}

uint32_t WorkerAggTable::find_or_insert(std::string_view key_bytes, uint64_t h,
                                        const std::vector<ColumnVector>* key_cols, uint16_t row,
                                        const std::vector<Value>* prebuilt_keys) {
    if ((entries_.size() + 1) * 10 >= buckets_.size() * 6) {
        rehash(buckets_.size() * 2);
    }
    size_t mask = buckets_.size() - 1;
    size_t pos = static_cast<size_t>(h) & mask;
    while (buckets_[pos] != EMPTY_SLOT) {
        uint32_t eidx = buckets_[pos];
        if (entries_[eidx].key_bytes == key_bytes) {
            return eidx;
        }
        pos = (pos + 1) & mask;
    }

    uint32_t new_idx = static_cast<uint32_t>(entries_.size());
    GroupEntry entry;
    entry.key_bytes.assign(key_bytes);
    if (prebuilt_keys) {
        entry.key_vals = *prebuilt_keys;
    } else if (key_cols) {
        entry.key_vals.reserve(key_cols->size());
        for (const auto& kc : *key_cols) {
            entry.key_vals.push_back(kc.get_value(row));
        }
    }
    entry.states.resize(aggs_.size());
    entries_.push_back(std::move(entry));
    buckets_[pos] = new_idx;
    return new_idx;
}

void WorkerAggTable::update_agg_state(size_t agg_idx, AggSlotState& st, const ColumnVector& col,
                                      uint16_t row) const {
    const auto& spec = aggs_[agg_idx];
    if (spec.func == AggFunc::COUNT_STAR) {
        ++st.count;
        return;
    }
    if (col.validity.is_null(row)) return;
    ++st.count;

    if (spec.func == AggFunc::COUNT) return;

    if (spec.func == AggFunc::SUM) {
        if (spec.out_type == ColumnType::INT64) {
            st.sum_i64 += col.get_i64(row);
        } else {
            double x = (col.type == ColumnType::FLOAT64) ? col.f64_data[row]
                                                         : static_cast<double>(col.get_i64(row));
            st.sum_f64 += x;
        }
        st.has_val = true;
        return;
    }

    if (spec.func == AggFunc::AVG || spec.func == AggFunc::STDDEV) {
        double x = (col.type == ColumnType::FLOAT64) ? col.f64_data[row]
                                                     : static_cast<double>(col.get_i64(row));
        st.welford.update(x);
        st.has_val = true;
        return;
    }

    if (spec.func == AggFunc::MIN || spec.func == AggFunc::MAX) {
        Value v = col.get_value(row);
        if (!st.has_val) {
            st.min_val = v;
            st.max_val = v;
            st.has_val = true;
            return;
        }
        auto less_than = [](const Value& a, const Value& b) {
            if (a.type == ColumnType::STRING) return a.str < b.str;
            if (a.type == ColumnType::FLOAT64) return a.f64 < b.f64;
            if (a.type == ColumnType::BOOL) return !a.b && b.b;
            return a.i64 < b.i64;
        };
        if (spec.func == AggFunc::MIN && less_than(v, st.min_val)) st.min_val = std::move(v);
        if (spec.func == AggFunc::MAX && less_than(st.max_val, v)) st.max_val = std::move(v);
    }
}

void WorkerAggTable::merge_agg_state(const AggSpec& spec, AggSlotState& dst,
                                     const AggSlotState& src) {
    if (spec.func == AggFunc::COUNT_STAR || spec.func == AggFunc::COUNT) {
        dst.count += src.count;
        return;
    }
    if (!src.has_val) return;
    if (spec.func == AggFunc::SUM) {
        dst.count += src.count;
        dst.sum_i64 += src.sum_i64;
        dst.sum_f64 += src.sum_f64;
        dst.has_val = true;
        return;
    }
    if (spec.func == AggFunc::AVG || spec.func == AggFunc::STDDEV) {
        dst.count += src.count;
        dst.welford.merge(src.welford);
        dst.has_val = true;
        return;
    }
    if (spec.func == AggFunc::MIN) {
        if (!dst.has_val) {
            dst.min_val = src.min_val;
            dst.has_val = true;
            return;
        }
        bool lt = false;
        if (src.min_val.type == ColumnType::STRING) lt = src.min_val.str < dst.min_val.str;
        else if (src.min_val.type == ColumnType::FLOAT64) lt = src.min_val.f64 < dst.min_val.f64;
        else if (src.min_val.type == ColumnType::BOOL) lt = !src.min_val.b && dst.min_val.b;
        else lt = src.min_val.i64 < dst.min_val.i64;
        if (lt) dst.min_val = src.min_val;
        return;
    }
    if (spec.func == AggFunc::MAX) {
        if (!dst.has_val) {
            dst.max_val = src.max_val;
            dst.has_val = true;
            return;
        }
        bool gt = false;
        if (src.max_val.type == ColumnType::STRING) gt = src.max_val.str > dst.max_val.str;
        else if (src.max_val.type == ColumnType::FLOAT64) gt = src.max_val.f64 > dst.max_val.f64;
        else if (src.max_val.type == ColumnType::BOOL) gt = src.max_val.b && !dst.max_val.b;
        else gt = src.max_val.i64 > dst.max_val.i64;
        if (gt) dst.max_val = src.max_val;
    }
}

void WorkerAggTable::consume(const VectorBatch& batch) {
    uint16_t n = batch.sel.count;
    if (n == 0) return;

    for (size_t k = 0; k < group_exprs_.size(); ++k) {
        FilterOperator::eval_expr(group_exprs_[k], batch, scratch_key_cols_[k]);
    }
    for (size_t a = 0; a < aggs_.size(); ++a) {
        if (aggs_[a].func != AggFunc::COUNT_STAR && aggs_[a].arg) {
            FilterOperator::eval_expr(aggs_[a].arg, batch, scratch_arg_cols_[a]);
        }
    }

    if (group_exprs_.empty()) {
        if (entries_.empty()) {
            GroupEntry e;
            e.states.resize(aggs_.size());
            entries_.push_back(std::move(e));
        }
        auto& st_vec = entries_[0].states;
        for (uint16_t r = 0; r < n; ++r) {
            for (size_t a = 0; a < aggs_.size(); ++a) {
                update_agg_state(a, st_vec[a], scratch_arg_cols_[a], r);
            }
        }
        return;
    }

    for (uint16_t r = 0; r < n; ++r) {
        encode_key(scratch_key_cols_, r, scratch_key_);
        uint64_t h = hash_bytes(scratch_key_);
        uint32_t slot = find_or_insert(scratch_key_, h, &scratch_key_cols_, r, nullptr);
        auto& st_vec = entries_[slot].states;
        for (size_t a = 0; a < aggs_.size(); ++a) {
            update_agg_state(a, st_vec[a], scratch_arg_cols_[a], r);
        }
    }
}

void WorkerAggTable::merge_from(const WorkerAggTable& other) {
    if (other.entries_.empty()) return;
    if (group_exprs_.empty()) {
        if (entries_.empty()) {
            GroupEntry e;
            e.states.resize(aggs_.size());
            entries_.push_back(std::move(e));
        }
        for (size_t a = 0; a < aggs_.size(); ++a) {
            merge_agg_state(aggs_[a], entries_[0].states[a], other.entries_[0].states[a]);
        }
        return;
    }

    for (const auto& oe : other.entries_) {
        uint64_t h = hash_bytes(oe.key_bytes);
        uint32_t slot = find_or_insert(oe.key_bytes, h, nullptr, 0, &oe.key_vals);
        auto& st_vec = entries_[slot].states;
        for (size_t a = 0; a < aggs_.size(); ++a) {
            merge_agg_state(aggs_[a], st_vec[a], oe.states[a]);
        }
    }
}

MaterializedTable WorkerAggTable::finalize(const TableSchema& out_schema) const {
    MaterializedTable out;
    out.schema = out_schema;
    if (entries_.empty()) return out;

    size_t num_keys = key_types_.size();
    size_t idx = 0;
    while (idx < entries_.size()) {
        uint16_t take = static_cast<uint16_t>(std::min<size_t>(VECTOR_SIZE, entries_.size() - idx));
        VectorBatch batch(out_schema);
        batch.raw_count = take;
        batch.sel.set_identity(take);

        for (uint16_t r = 0; r < take; ++r) {
            const auto& ge = entries_[idx + r];
            for (size_t k = 0; k < num_keys; ++k) {
                const auto& kv = ge.key_vals[k];
                auto& col = batch.columns[k];
                if (kv.is_null) {
                    col.validity.set_null(r);
                    if (col.type == ColumnType::STRING) col.str_data.append("");
                    continue;
                }
                switch (col.type) {
                    case ColumnType::INT64:
                    case ColumnType::TIMESTAMP_NS:
                        col.i64_data[r] = kv.i64;
                        break;
                    case ColumnType::FLOAT64:
                        col.f64_data[r] = kv.f64;
                        break;
                    case ColumnType::BOOL:
                        col.bool_data[r] = kv.b ? 1 : 0;
                        break;
                    case ColumnType::STRING:
                        col.str_data.append(kv.str);
                        break;
                }
            }

            for (size_t a = 0; a < aggs_.size(); ++a) {
                const auto& spec = aggs_[a];
                const auto& st = ge.states[a];
                auto& col = batch.columns[num_keys + a];
                switch (spec.func) {
                    case AggFunc::COUNT_STAR:
                    case AggFunc::COUNT:
                        col.i64_data[r] = static_cast<int64_t>(st.count);
                        break;
                    case AggFunc::SUM:
                        if (!st.has_val) {
                            col.validity.set_null(r);
                        } else if (col.type == ColumnType::INT64) {
                            col.i64_data[r] = st.sum_i64;
                        } else {
                            col.f64_data[r] = st.sum_f64;
                        }
                        break;
                    case AggFunc::MIN:
                        if (!st.has_val) {
                            col.validity.set_null(r);
                            if (col.type == ColumnType::STRING) col.str_data.append("");
                        } else if (col.type == ColumnType::STRING) {
                            col.str_data.append(st.min_val.str);
                        } else if (col.type == ColumnType::FLOAT64) {
                            col.f64_data[r] = st.min_val.f64;
                        } else if (col.type == ColumnType::BOOL) {
                            col.bool_data[r] = st.min_val.b ? 1 : 0;
                        } else {
                            col.i64_data[r] = st.min_val.i64;
                        }
                        break;
                    case AggFunc::MAX:
                        if (!st.has_val) {
                            col.validity.set_null(r);
                            if (col.type == ColumnType::STRING) col.str_data.append("");
                        } else if (col.type == ColumnType::STRING) {
                            col.str_data.append(st.max_val.str);
                        } else if (col.type == ColumnType::FLOAT64) {
                            col.f64_data[r] = st.max_val.f64;
                        } else if (col.type == ColumnType::BOOL) {
                            col.bool_data[r] = st.max_val.b ? 1 : 0;
                        } else {
                            col.i64_data[r] = st.max_val.i64;
                        }
                        break;
                    case AggFunc::AVG:
                        if (st.welford.count == 0) {
                            col.validity.set_null(r);
                        } else {
                            col.f64_data[r] = st.welford.mean;
                        }
                        break;
                    case AggFunc::STDDEV:
                        if (st.welford.count < 2) {
                            col.validity.set_null(r);
                        } else {
                            double var = st.welford.m2 / static_cast<double>(st.welford.count - 1);
                            col.f64_data[r] = std::sqrt(std::max(0.0, var));
                        }
                        break;
                }
            }
        }

        out.batches.push_back(std::move(batch));
        idx += take;
    }
    return out;
}

TableSchema MorselHashAggregate::infer_schema(const std::vector<ExprPtr>& group_exprs,
                                              const std::vector<std::string>& group_names,
                                              const std::vector<AggSpec>& aggs,
                                              const TableSchema& input_schema) {
    TableSchema schema;
    for (size_t k = 0; k < group_exprs.size(); ++k) {
        ColumnSchema cs;
        cs.name = k < group_names.size() ? group_names[k] : ("g_" + std::to_string(k));
        cs.type = group_exprs[k]->kind == Expr::Kind::TIME_BUCKET
                      ? ColumnType::TIMESTAMP_NS
                      : (group_exprs[k]->bound_col_idx >= 0
                             ? input_schema.columns[static_cast<size_t>(group_exprs[k]->bound_col_idx)].type
                             : group_exprs[k]->bound_type);
        cs.nullable = true;
        schema.columns.push_back(std::move(cs));
    }
    for (const auto& a : aggs) {
        ColumnSchema cs;
        cs.name = a.out_name;
        cs.type = a.out_type;
        cs.nullable = true;
        schema.columns.push_back(std::move(cs));
    }
    return schema;
}

MaterializedTable MorselHashAggregate::merge_workers(std::vector<WorkerAggTable>& workers,
                                                    const TableSchema& out_schema,
                                                    bool is_global_agg,
                                                    const std::vector<AggSpec>& aggs) {
    if (workers.empty()) return MaterializedTable{out_schema, {}};
    for (size_t i = 1; i < workers.size(); ++i) {
        workers[0].merge_from(workers[i]);
    }
    auto res = workers[0].finalize(out_schema);
    if (is_global_agg && res.batches.empty()) {
        // SQL standard: global aggregate over 0 input rows returns 1 row (COUNT=0, others=NULL).
        VectorBatch batch(out_schema);
        batch.raw_count = 1;
        batch.sel.set_identity(1);
        for (size_t a = 0; a < aggs.size(); ++a) {
            if (aggs[a].func == AggFunc::COUNT_STAR || aggs[a].func == AggFunc::COUNT) {
                batch.columns[a].i64_data[0] = 0;
            } else {
                batch.columns[a].validity.set_null(0);
                if (batch.columns[a].type == ColumnType::STRING) {
                    batch.columns[a].str_data.append("");
                }
            }
        }
        res.batches.push_back(std::move(batch));
    }
    return res;
}

}  // namespace chronovec
