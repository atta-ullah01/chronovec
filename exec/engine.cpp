#include "exec/engine.hpp"

#include "exec/planner/physical_planner.hpp"
#include "exec/planner/sql_adapter.hpp"

namespace chronovec {

Database::Database(std::filesystem::path db_dir, size_t num_threads)
    : catalog_(std::move(db_dir)), pool_(num_threads) {}

void Database::create_table(const std::string& name, const TableSchema& schema,
                            const std::vector<std::string>& sort_by, bool if_not_exists) {
    catalog_.create_table(name, schema, sort_by, if_not_exists);
}

bool Database::has_table(const std::string& name) const {
    return catalog_.has_table(name);
}

std::vector<std::string> Database::list_tables() const {
    return catalog_.list_tables();
}

TableMetadata Database::table_stats(const std::string& name) const {
    return catalog_.get_table(name);
}

SegmentStats Database::ingest_batches(const std::string& table_name,
                                      const std::vector<VectorBatch>& batches,
                                      uint32_t row_group_size) {
    auto meta = catalog_.get_table(table_name);
    auto seg_path = catalog_.allocate_segment_path(table_name);
    CvecWriter writer(seg_path, meta.schema, row_group_size);
    for (const auto& b : batches) {
        writer.append_batch(b);
    }
    SegmentStats stats = writer.finalize();
    catalog_.register_segment(table_name, stats);
    return stats;
}

QueryResult Database::sql(std::string_view query_sql) {
    SelectQuery parsed = SqlAdapter::parse(query_sql);
    ExplainMetrics metrics;
    MaterializedTable tbl = PhysicalPlanner::execute(catalog_, parsed, pool_, metrics);
    return QueryResult(std::move(tbl), std::move(metrics));
}

void Database::reload_catalog() {
    catalog_.reload();
}

}  // namespace chronovec
