#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#include "core/storage/cvec_writer.hpp"
#include "exec/engine.hpp"
#include "exec/operators/operator.hpp"

#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace py = pybind11;

// Apache Arrow C Data Interface ABI structs (stable across Arrow versions).
extern "C" {

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema {
    const char* format;
    const char* name;
    const char* metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema** children;
    struct ArrowSchema* dictionary;
    void (*release)(struct ArrowSchema*);
    void* private_data;
};

struct ArrowArray {
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void** buffers;
    struct ArrowArray** children;
    struct ArrowArray* dictionary;
    void (*release)(struct ArrowArray*);
    void* private_data;
};

#endif  // ARROW_C_DATA_INTERFACE

}  // extern "C"

namespace chronovec {
namespace {

const char* arrow_format_for(ColumnType t) {
    switch (t) {
        case ColumnType::INT64: return "l";
        case ColumnType::FLOAT64: return "g";
        case ColumnType::TIMESTAMP_NS: return "tsn:";
        case ColumnType::BOOL: return "b";
        case ColumnType::STRING: return "u";
    }
    return "l";
}

struct SchemaPrivate {
    std::vector<std::string> names;
    std::vector<ArrowSchema> child_structs;
    std::vector<ArrowSchema*> child_ptrs;
};

void release_arrow_schema(ArrowSchema* schema) {
    if (!schema || !schema->release) return;
    schema->release = nullptr;
    auto* priv = static_cast<SchemaPrivate*>(schema->private_data);
    delete priv;
    schema->private_data = nullptr;
}

void release_child_schema(ArrowSchema* schema) {
    if (!schema || !schema->release) return;
    schema->release = nullptr;
}

struct ArrayChildPrivate {
    std::shared_ptr<VectorBatch> batch_keepalive;
    std::vector<const void*> buffers;
    std::vector<uint8_t> packed_bools;  // Arrow BOOL is bit-packed
};

struct ArrayStructPrivate {
    std::shared_ptr<VectorBatch> batch_keepalive;
    std::vector<const void*> top_buffers{nullptr};
    std::vector<ArrowArray> child_structs;
    std::vector<ArrowArray*> child_ptrs;
    std::vector<std::unique_ptr<ArrayChildPrivate>> child_privs;
};

void release_child_array(ArrowArray* arr) {
    if (!arr || !arr->release) return;
    arr->release = nullptr;
    auto* priv = static_cast<ArrayChildPrivate*>(arr->private_data);
    delete priv;
    arr->private_data = nullptr;
}

void release_struct_array(ArrowArray* arr) {
    if (!arr || !arr->release) return;
    arr->release = nullptr;
    auto* priv = static_cast<ArrayStructPrivate*>(arr->private_data);
    delete priv;
    arr->private_data = nullptr;
}

void capsule_destructor_schema(PyObject* cap) {
    auto* s = static_cast<ArrowSchema*>(PyCapsule_GetPointer(cap, "arrow_schema"));
    if (s) {
        if (s->release) s->release(s);
        delete s;
    }
}

void capsule_destructor_array(PyObject* cap) {
    auto* a = static_cast<ArrowArray*>(PyCapsule_GetPointer(cap, "arrow_array"));
    if (a) {
        if (a->release) a->release(a);
        delete a;
    }
}

py::capsule make_schema_capsule(const TableSchema& schema) {
    auto* root = new ArrowSchema{};
    auto* priv = new SchemaPrivate{};
    size_t ncols = schema.columns.size();
    priv->names.reserve(ncols);
    priv->child_structs.resize(ncols);
    priv->child_ptrs.resize(ncols);

    for (size_t i = 0; i < ncols; ++i) {
        priv->names.push_back(schema.columns[i].name);
        auto& cs = priv->child_structs[i];
        cs.format = arrow_format_for(schema.columns[i].type);
        cs.name = priv->names.back().c_str();
        cs.metadata = nullptr;
        cs.flags = schema.columns[i].nullable ? ARROW_FLAG_NULLABLE : 0;
        cs.n_children = 0;
        cs.children = nullptr;
        cs.dictionary = nullptr;
        cs.release = &release_child_schema;
        cs.private_data = nullptr;
        priv->child_ptrs[i] = &cs;
    }

    root->format = "+s";
    root->name = "";
    root->metadata = nullptr;
    root->flags = 0;
    root->n_children = static_cast<int64_t>(ncols);
    root->children = ncols > 0 ? priv->child_ptrs.data() : nullptr;
    root->dictionary = nullptr;
    root->release = &release_arrow_schema;
    root->private_data = priv;

    return py::capsule(root, "arrow_schema", &capsule_destructor_schema);
}

py::capsule make_array_capsule(const std::shared_ptr<VectorBatch>& batch, const TableSchema& schema) {
    // Ensure identity selection and materialized dictionaries so buffers match Arrow ABI directly.
    std::shared_ptr<VectorBatch> export_batch = batch;
    bool needs_compact = !batch->sel.is_identity;
    if (!needs_compact) {
        for (const auto& c : batch->columns) {
            if (c.is_dict_encoded) {
                needs_compact = true;
                break;
            }
        }
    }
    if (needs_compact) {
        export_batch = std::make_shared<VectorBatch>(compact_batch(*batch, schema));
    }

    uint16_t n = export_batch->sel.count;
    size_t ncols = schema.columns.size();

    auto* root = new ArrowArray{};
    auto* priv = new ArrayStructPrivate{};
    priv->batch_keepalive = export_batch;
    priv->child_structs.resize(ncols);
    priv->child_ptrs.resize(ncols);
    priv->child_privs.resize(ncols);

    for (size_t c = 0; c < ncols; ++c) {
        const auto& col = export_batch->columns[c];
        auto cpriv = std::make_unique<ArrayChildPrivate>();
        cpriv->batch_keepalive = export_batch;

        const void* validity_ptr = nullptr;
        int64_t null_cnt = 0;
        if (!col.validity.all_valid) {
            uint32_t valid_cnt = col.validity.count_valid(n);
            null_cnt = static_cast<int64_t>(n) - static_cast<int64_t>(valid_cnt);
            if (null_cnt > 0) {
                validity_ptr = col.validity.words.data();
            }
        }

        auto& ca = priv->child_structs[c];
        ca.length = static_cast<int64_t>(n);
        ca.null_count = null_cnt;
        ca.offset = 0;
        ca.n_children = 0;
        ca.children = nullptr;
        ca.dictionary = nullptr;
        ca.release = &release_child_array;

        switch (col.type) {
            case ColumnType::INT64:
            case ColumnType::TIMESTAMP_NS:
                cpriv->buffers = {validity_ptr, col.i64_data.data()};
                ca.n_buffers = 2;
                break;
            case ColumnType::FLOAT64:
                cpriv->buffers = {validity_ptr, col.f64_data.data()};
                ca.n_buffers = 2;
                break;
            case ColumnType::BOOL: {
                size_t nbytes = (static_cast<size_t>(n) + 7) / 8;
                cpriv->packed_bools.assign(nbytes, 0);
                for (uint16_t i = 0; i < n; ++i) {
                    if (col.bool_data[i]) {
                        cpriv->packed_bools[i >> 3] |= static_cast<uint8_t>(1U << (i & 7U));
                    }
                }
                cpriv->buffers = {validity_ptr, cpriv->packed_bools.data()};
                ca.n_buffers = 2;
                break;
            }
            case ColumnType::STRING: {
                cpriv->buffers = {validity_ptr, col.str_data.offsets.data(),
                                  col.str_data.data.data()};
                ca.n_buffers = 3;
                break;
            }
        }
        ca.buffers = cpriv->buffers.data();
        ca.private_data = cpriv.get();
        priv->child_privs[c] = std::move(cpriv);
        priv->child_ptrs[c] = &ca;
    }

    root->length = static_cast<int64_t>(n);
    root->null_count = 0;
    root->offset = 0;
    root->n_buffers = 1;
    root->n_children = static_cast<int64_t>(ncols);
    root->buffers = priv->top_buffers.data();
    root->children = ncols > 0 ? priv->child_ptrs.data() : nullptr;
    root->dictionary = nullptr;
    root->release = &release_struct_array;
    root->private_data = priv;

    return py::capsule(root, "arrow_array", &capsule_destructor_array);
}

class PyQueryResult {
public:
    explicit PyQueryResult(QueryResult res)
        : schema_(res.schema()), metrics_(res.explain_metrics()) {
        batches_.reserve(res.batches().size());
        for (const auto& b : res.batches()) {
            batches_.push_back(std::make_shared<VectorBatch>(b));
        }
    }

    uint64_t row_count() const noexcept {
        uint64_t n = 0;
        for (const auto& b : batches_) n += b->sel.count;
        return n;
    }

    py::list schema_info() const {
        py::list out;
        for (const auto& c : schema_.columns) {
            py::dict d;
            d["name"] = c.name;
            d["type"] = std::string(column_type_name(c.type));
            d["nullable"] = c.nullable;
            out.append(std::move(d));
        }
        return out;
    }

    py::dict explain_metrics() const {
        py::dict d;
        d["rows_scanned"] = metrics_.rows_scanned;
        d["row_groups_total"] = metrics_.row_groups_total;
        d["row_groups_pruned"] = metrics_.row_groups_pruned;
        d["zonemap_chunks_skipped"] = metrics_.zonemap_chunks_skipped;
        d["rows_returned"] = metrics_.rows_returned;
        d["elapsed_ms"] = metrics_.elapsed_ms;
        d["plan_summary"] = metrics_.plan_summary;
        return d;
    }

    py::list export_arrow_batches() const {
        py::list pairs;
        for (const auto& b : batches_) {
            if (b->sel.count == 0) continue;
            pairs.append(py::make_tuple(make_schema_capsule(schema_), make_array_capsule(b, schema_)));
        }
        return pairs;
    }

private:
    TableSchema schema_;
    ExplainMetrics metrics_;
    std::vector<std::shared_ptr<VectorBatch>> batches_;
};

class PyDatabase {
public:
    PyDatabase(const std::string& path, size_t num_threads) : db_(path, num_threads) {}

    void create_table(const std::string& name, const py::list& cols,
                      const std::vector<std::string>& sort_by, bool if_not_exists) {
        TableSchema schema;
        for (const auto& item : cols) {
            auto tup = item.cast<py::tuple>();
            ColumnSchema cs;
            cs.name = tup[0].cast<std::string>();
            cs.type = column_type_from_name(tup[1].cast<std::string>());
            cs.nullable = tup.size() > 2 ? tup[2].cast<bool>() : true;
            schema.columns.push_back(std::move(cs));
        }
        db_.create_table(name, schema, sort_by, if_not_exists);
    }

    bool has_table(const std::string& name) const { return db_.has_table(name); }
    std::vector<std::string> list_tables() const { return db_.list_tables(); }
    void reload() { db_.reload_catalog(); }

    py::dict table_stats(const std::string& name) const {
        auto meta = db_.table_stats(name);
        py::dict d;
        d["name"] = meta.name;
        d["sort_by"] = meta.sort_by;
        py::list cols;
        for (const auto& c : meta.schema.columns) {
            py::dict cd;
            cd["name"] = c.name;
            cd["type"] = std::string(column_type_name(c.type));
            cd["nullable"] = c.nullable;
            cols.append(std::move(cd));
        }
        d["columns"] = std::move(cols);

        uint64_t total_rows = 0, raw_bytes = 0, comp_bytes = 0, total_rgs = 0;
        py::list segs;
        for (const auto& s : meta.segments) {
            total_rows += s.row_count;
            raw_bytes += s.raw_bytes;
            comp_bytes += s.compressed_bytes;
            total_rgs += s.num_row_groups;
            py::dict sd;
            sd["filename"] = s.filename;
            sd["row_count"] = s.row_count;
            sd["num_row_groups"] = s.num_row_groups;
            sd["raw_bytes"] = s.raw_bytes;
            sd["compressed_bytes"] = s.compressed_bytes;
            sd["codecs"] = s.codecs;
            segs.append(std::move(sd));
        }
        d["total_rows"] = total_rows;
        d["total_row_groups"] = total_rgs;
        d["raw_bytes"] = raw_bytes;
        d["compressed_bytes"] = comp_bytes;
        d["compression_ratio"] =
            comp_bytes > 0 ? static_cast<double>(raw_bytes) / static_cast<double>(comp_bytes) : 1.0;
        d["segments"] = std::move(segs);
        return d;
    }

    // High-speed columnar ingest directly from Python column buffers (NumPy arrays / Arrow-backed buffers).
    // Each column tuple: (type_name, valid_mask_uint8_or_none, data_buffer_or_offsets, str_bytes_or_none)
    py::dict ingest_columnar(const std::string& table_name, uint64_t num_rows,
                             const py::list& columns, uint32_t row_group_size) {
        auto meta = db_.table_stats(table_name);
        if (columns.size() != meta.schema.columns.size()) {
            throw std::invalid_argument("Column count mismatch during ingest");
        }
        if (num_rows == 0) {
            py::dict out;
            out["total_rows"] = 0;
            out["num_row_groups"] = 0;
            return out;
        }

        struct ColView {
            ColumnType type;
            const uint8_t* valid_mask = nullptr;
            const int64_t* i64_ptr = nullptr;
            const double* f64_ptr = nullptr;
            const uint8_t* bool_ptr = nullptr;
            const int32_t* str_off32 = nullptr;
            const int64_t* str_off64 = nullptr;
            const char* str_chars = nullptr;
            py::object keep_valid;
            py::object keep_data;
            py::object keep_chars;
        };

        std::vector<ColView> views(meta.schema.columns.size());
        for (size_t c = 0; c < views.size(); ++c) {
            auto tup = columns[c].cast<py::tuple>();
            views[c].type = meta.schema.columns[c].type;
            if (!tup[0].is_none()) {
                py::array_t<uint8_t, py::array::c_style | py::array::forcecast> vm(tup[0]);
                views[c].valid_mask = vm.data();
                views[c].keep_valid = vm;
            }
            if (views[c].type == ColumnType::INT64 || views[c].type == ColumnType::TIMESTAMP_NS) {
                py::array_t<int64_t, py::array::c_style | py::array::forcecast> arr(tup[1]);
                views[c].i64_ptr = arr.data();
                views[c].keep_data = arr;
            } else if (views[c].type == ColumnType::FLOAT64) {
                py::array_t<double, py::array::c_style | py::array::forcecast> arr(tup[1]);
                views[c].f64_ptr = arr.data();
                views[c].keep_data = arr;
            } else if (views[c].type == ColumnType::BOOL) {
                py::array_t<uint8_t, py::array::c_style | py::array::forcecast> arr(tup[1]);
                views[c].bool_ptr = arr.data();
                views[c].keep_data = arr;
            } else if (views[c].type == ColumnType::STRING) {
                py::array offs(tup[1]);
                if (offs.dtype().is(py::dtype::of<int64_t>())) {
                    auto a64 = py::array_t<int64_t, py::array::c_style | py::array::forcecast>(tup[1]);
                    views[c].str_off64 = a64.data();
                    views[c].keep_data = a64;
                } else {
                    auto a32 = py::array_t<int32_t, py::array::c_style | py::array::forcecast>(tup[1]);
                    views[c].str_off32 = a32.data();
                    views[c].keep_data = a32;
                }
                py::buffer ch_buf(tup[2]);
                py::buffer_info ch_info = ch_buf.request();
                views[c].str_chars = static_cast<const char*>(ch_info.ptr);
                views[c].keep_chars = ch_buf;
            }
        }

        return ingest_streaming_impl(table_name, num_rows, views, row_group_size);
    }

    PyQueryResult sql(const std::string& query) {
        py::gil_scoped_release release;
        return PyQueryResult(db_.sql(query));
    }

private:

    template <typename ViewsVec>
    py::dict ingest_streaming_impl(const std::string& table_name, uint64_t num_rows,
                                   const ViewsVec& views, uint32_t row_group_size) {
        std::vector<VectorBatch> batches;
        auto meta = db_.table_stats(table_name);
        uint64_t pos = 0;
        SegmentStats total_stats;

        auto flush_chunk = [&]() {
            if (batches.empty()) return;
            py::gil_scoped_release release;
            auto st = db_.ingest_batches(table_name, batches, row_group_size);
            total_stats.total_rows += st.total_rows;
            total_stats.num_row_groups += st.num_row_groups;
            total_stats.raw_bytes += st.raw_bytes;
            total_stats.compressed_bytes += st.compressed_bytes;
            total_stats.last_codecs = st.last_codecs;
            total_stats.path = st.path;
            batches.clear();
        };

        while (pos < num_rows) {
            uint16_t take = static_cast<uint16_t>(std::min<uint64_t>(VECTOR_SIZE, num_rows - pos));
            VectorBatch b(meta.schema);
            b.raw_count = take;
            b.sel.set_identity(take);

            for (size_t c = 0; c < views.size(); ++c) {
                const auto& v = views[c];
                auto& dst = b.columns[c];
                if (v.valid_mask) {
                    for (uint16_t i = 0; i < take; ++i) {
                        if (!v.valid_mask[pos + i]) dst.validity.set_null(i);
                    }
                }
                switch (v.type) {
                    case ColumnType::INT64:
                    case ColumnType::TIMESTAMP_NS:
                        std::memcpy(dst.i64_data.data(), v.i64_ptr + pos,
                                    static_cast<size_t>(take) * sizeof(int64_t));
                        break;
                    case ColumnType::FLOAT64:
                        std::memcpy(dst.f64_data.data(), v.f64_ptr + pos,
                                    static_cast<size_t>(take) * sizeof(double));
                        break;
                    case ColumnType::BOOL:
                        std::memcpy(dst.bool_data.data(), v.bool_ptr + pos,
                                    static_cast<size_t>(take) * sizeof(uint8_t));
                        break;
                    case ColumnType::STRING: {
                        for (uint16_t i = 0; i < take; ++i) {
                            uint64_t idx = pos + i;
                            if (v.valid_mask && !v.valid_mask[idx]) {
                                dst.str_data.append("");
                            } else {
                                int64_t s = v.str_off64 ? v.str_off64[idx] : v.str_off32[idx];
                                int64_t e = v.str_off64 ? v.str_off64[idx + 1] : v.str_off32[idx + 1];
                                dst.str_data.append(std::string_view(v.str_chars + s, static_cast<size_t>(e - s)));
                            }
                        }
                        break;
                    }
                }
            }
            batches.push_back(std::move(b));
            pos += take;
            // Flush every ~1M rows (512 * 2048) to keep ingest memory bounded.
            if (batches.size() >= 512) {
                flush_chunk();
            }
        }
        flush_chunk();

        py::dict out;
        out["path"] = total_stats.path;
        out["total_rows"] = total_stats.total_rows;
        out["num_row_groups"] = total_stats.num_row_groups;
        out["raw_bytes"] = total_stats.raw_bytes;
        out["compressed_bytes"] = total_stats.compressed_bytes;
        return out;
    }

    Database db_;
};

}  // namespace
}  // namespace chronovec

PYBIND11_MODULE(_chronovec, m) {
    m.doc() = "ChronoVec C++20 vectorized time-series query engine bindings";

    py::class_<chronovec::PyQueryResult>(m, "QueryResult")
        .def("row_count", &chronovec::PyQueryResult::row_count)
        .def("schema_info", &chronovec::PyQueryResult::schema_info)
        .def("explain_metrics", &chronovec::PyQueryResult::explain_metrics)
        .def("export_arrow_batches", &chronovec::PyQueryResult::export_arrow_batches);

    py::class_<chronovec::PyDatabase>(m, "Database")
        .def(py::init<const std::string&, size_t>(), py::arg("path"), py::arg("num_threads") = 0)
        .def("create_table", &chronovec::PyDatabase::create_table,
             py::arg("name"), py::arg("columns"),
             py::arg("sort_by") = std::vector<std::string>{},
             py::arg("if_not_exists") = true)
        .def("has_table", &chronovec::PyDatabase::has_table)
        .def("list_tables", &chronovec::PyDatabase::list_tables)
        .def("reload", &chronovec::PyDatabase::reload)
        .def("table_stats", &chronovec::PyDatabase::table_stats)
        .def("ingest_columnar", &chronovec::PyDatabase::ingest_columnar,
             py::arg("table_name"), py::arg("num_rows"), py::arg("columns"),
             py::arg("row_group_size") = chronovec::DEFAULT_ROW_GROUP_SIZE)
        .def("sql", &chronovec::PyDatabase::sql, py::arg("query"));
}
