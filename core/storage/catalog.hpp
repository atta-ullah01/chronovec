#pragma once

#include "core/storage/cvec_format.hpp"
#include "core/types.hpp"

#include <filesystem>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace chronovec {

struct SegmentEntry {
    std::string filename;  // relative to db_dir/tables/<table>/
    uint64_t row_count = 0;
    uint32_t num_row_groups = 0;
    uint64_t raw_bytes = 0;
    uint64_t compressed_bytes = 0;
    std::vector<std::string> codecs;
};

struct TableMetadata {
    std::string name;
    TableSchema schema;
    std::vector<std::string> sort_by;
    std::vector<SegmentEntry> segments;
    uint64_t next_segment_id = 1;
};

class Catalog {
public:
    explicit Catalog(std::filesystem::path db_dir);

    const std::filesystem::path& db_dir() const noexcept { return db_dir_; }

    void create_table(const std::string& name, const TableSchema& schema,
                      const std::vector<std::string>& sort_by = {},
                      bool if_not_exists = true);

    bool has_table(const std::string& name) const;
    TableMetadata get_table(const std::string& name) const;
    std::vector<std::string> list_tables() const;

    // Allocates a new segment filename like "seg_000001.cvec" inside tables/<name>/.
    std::filesystem::path allocate_segment_path(const std::string& table_name);
    void register_segment(const std::string& table_name, const SegmentStats& stats);

    void reload();

private:
    void save_locked() const;
    void load_locked();

    std::filesystem::path db_dir_;
    std::filesystem::path catalog_path_;
    mutable std::mutex mu_;
    std::unordered_map<std::string, TableMetadata> tables_;
};

}  // namespace chronovec
