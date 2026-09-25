#pragma once

#include "core/storage/catalog.hpp"
#include "core/storage/cvec_writer.hpp"
#include "core/types.hpp"
#include "core/vector.hpp"
#include "exec/operators/operator.hpp"
#include "exec/scheduler/morsel_pool.hpp"

#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace chronovec {

class QueryResult {
public:
    QueryResult(MaterializedTable data, ExplainMetrics metrics)
        : data_(std::move(data)), metrics_(std::move(metrics)) {}

    const TableSchema& schema() const noexcept { return data_.schema; }
    const std::vector<VectorBatch>& batches() const noexcept { return data_.batches; }
    uint64_t row_count() const noexcept { return data_.total_rows(); }
    const ExplainMetrics& explain_metrics() const noexcept { return metrics_; }
    const MaterializedTable& table() const noexcept { return data_; }

private:
    MaterializedTable data_;
    ExplainMetrics metrics_;
};

class Database {
public:
    explicit Database(std::filesystem::path db_dir, size_t num_threads = 0);

    void create_table(const std::string& name, const TableSchema& schema,
                      const std::vector<std::string>& sort_by = {},
                      bool if_not_exists = true);

    bool has_table(const std::string& name) const;
    std::vector<std::string> list_tables() const;
    TableMetadata table_stats(const std::string& name) const;

    // Appends batches into a new immutable .cvec segment and registers it atomically.
    SegmentStats ingest_batches(const std::string& table_name,
                                const std::vector<VectorBatch>& batches,
                                uint32_t row_group_size = DEFAULT_ROW_GROUP_SIZE);

    QueryResult sql(std::string_view query_sql);
    void reload_catalog();

private:
    Catalog catalog_;
    MorselPool pool_;
};

}  // namespace chronovec
