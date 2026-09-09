#include "core/storage/catalog.hpp"

#include "core/storage/json_lite.hpp"

#include <cstdio>
#include <fcntl.h>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <unistd.h>

namespace chronovec {

namespace {

void fsync_dir(const std::filesystem::path& dir) {
    int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
    if (dfd >= 0) {
        ::fsync(dfd);
        ::close(dfd);
    }
}

}  // namespace

Catalog::Catalog(std::filesystem::path db_dir)
    : db_dir_(std::move(db_dir)), catalog_path_(db_dir_ / "catalog.json") {
    std::filesystem::create_directories(db_dir_);
    std::lock_guard<std::mutex> lock(mu_);
    if (std::filesystem::exists(catalog_path_)) {
        load_locked();
    } else {
        save_locked();
    }
}

void Catalog::reload() {
    std::lock_guard<std::mutex> lock(mu_);
    tables_.clear();
    if (std::filesystem::exists(catalog_path_)) {
        load_locked();
    }
}

void Catalog::create_table(const std::string& name, const TableSchema& schema,
                           const std::vector<std::string>& sort_by, bool if_not_exists) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = tables_.find(name);
    if (it != tables_.end()) {
        if (!if_not_exists) {
            throw std::runtime_error("Table already exists: " + name);
        }
        if (!(it->second.schema == schema)) {
            throw std::runtime_error("Schema mismatch on existing table: " + name);
        }
        return;
    }

    TableMetadata meta;
    meta.name = name;
    meta.schema = schema;
    meta.sort_by = sort_by;
    meta.next_segment_id = 1;
    std::filesystem::create_directories(db_dir_ / "tables" / name);
    tables_.emplace(name, std::move(meta));
    save_locked();
}

bool Catalog::has_table(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mu_);
    return tables_.contains(name);
}

TableMetadata Catalog::get_table(const std::string& name) const {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = tables_.find(name);
    if (it == tables_.end()) {
        throw std::runtime_error("Table not found: " + name);
    }
    return it->second;
}

std::vector<std::string> Catalog::list_tables() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<std::string> out;
    out.reserve(tables_.size());
    for (const auto& [k, _] : tables_) out.push_back(k);
    std::sort(out.begin(), out.end());
    return out;
}

std::filesystem::path Catalog::allocate_segment_path(const std::string& table_name) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = tables_.find(table_name);
    if (it == tables_.end()) {
        throw std::runtime_error("Table not found: " + table_name);
    }
    uint64_t seg_id = it->second.next_segment_id++;
    std::ostringstream oss;
    oss << "seg_" << std::setw(6) << std::setfill('0') << seg_id << ".cvec";
    save_locked();
    return db_dir_ / "tables" / table_name / oss.str();
}

void Catalog::register_segment(const std::string& table_name, const SegmentStats& stats) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = tables_.find(table_name);
    if (it == tables_.end()) {
        throw std::runtime_error("Table not found: " + table_name);
    }
    SegmentEntry entry;
    entry.filename = std::filesystem::path(stats.path).filename().string();
    entry.row_count = stats.total_rows;
    entry.num_row_groups = stats.num_row_groups;
    entry.raw_bytes = stats.raw_bytes;
    entry.compressed_bytes = stats.compressed_bytes;
    for (CodecId c : stats.last_codecs) {
        entry.codecs.emplace_back(codec_name(c));
    }
    it->second.segments.push_back(std::move(entry));
    save_locked();
}

void Catalog::save_locked() const {
    json::JsonObject root;
    root["version"] = 1;
    json::JsonObject tbls;

    for (const auto& [name, meta] : tables_) {
        json::JsonObject t;
        json::JsonArray cols;
        for (const auto& c : meta.schema.columns) {
            json::JsonObject co;
            co["name"] = c.name;
            co["type"] = std::string(column_type_name(c.type));
            co["nullable"] = c.nullable;
            cols.emplace_back(std::move(co));
        }
        t["columns"] = std::move(cols);

        json::JsonArray sb;
        for (const auto& s : meta.sort_by) sb.emplace_back(s);
        t["sort_by"] = std::move(sb);
        t["next_segment_id"] = static_cast<int64_t>(meta.next_segment_id);

        json::JsonArray segs;
        for (const auto& seg : meta.segments) {
            json::JsonObject so;
            so["filename"] = seg.filename;
            so["row_count"] = static_cast<int64_t>(seg.row_count);
            so["num_row_groups"] = static_cast<int64_t>(seg.num_row_groups);
            so["raw_bytes"] = static_cast<int64_t>(seg.raw_bytes);
            so["compressed_bytes"] = static_cast<int64_t>(seg.compressed_bytes);
            json::JsonArray codecs_arr;
            for (const auto& cn : seg.codecs) codecs_arr.emplace_back(cn);
            so["codecs"] = std::move(codecs_arr);
            segs.emplace_back(std::move(so));
        }
        t["segments"] = std::move(segs);
        tbls[name] = std::move(t);
    }
    root["tables"] = std::move(tbls);

    std::string serialized = json::dumps(json::JsonValue(std::move(root)), 2) + "\n";
    std::filesystem::path tmp = catalog_path_.string() + ".tmp";

    int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        throw std::runtime_error("Failed to open temp catalog for atomic write");
    }
    size_t written = 0;
    while (written < serialized.size()) {
        ssize_t n = ::write(fd, serialized.data() + written, serialized.size() - written);
        if (n < 0) {
            ::close(fd);
            throw std::runtime_error("Failed writing temp catalog");
        }
        written += static_cast<size_t>(n);
    }
    ::fsync(fd);
    ::close(fd);

    std::filesystem::rename(tmp, catalog_path_);
    fsync_dir(db_dir_);
}

void Catalog::load_locked() {
    std::ifstream in(catalog_path_);
    if (!in) throw std::runtime_error("Failed to read catalog.json");
    std::ostringstream ss;
    ss << in.rdbuf();
    auto root = json::parse(ss.str());
    const auto& obj = root.as_object();
    auto it_tbls = obj.find("tables");
    if (it_tbls == obj.end()) return;

    for (const auto& [name, tval] : it_tbls->second.as_object()) {
        const auto& tobj = tval.as_object();
        TableMetadata meta;
        meta.name = name;
        for (const auto& colv : tobj.at("columns").as_array()) {
            const auto& co = colv.as_object();
            ColumnSchema cs;
            cs.name = co.at("name").as_string();
            cs.type = column_type_from_name(co.at("type").as_string());
            cs.nullable = co.at("nullable").as_bool();
            meta.schema.columns.push_back(std::move(cs));
        }
        if (tobj.contains("sort_by")) {
            for (const auto& s : tobj.at("sort_by").as_array()) {
                meta.sort_by.push_back(s.as_string());
            }
        }
        meta.next_segment_id = static_cast<uint64_t>(tobj.at("next_segment_id").as_int());
        if (tobj.contains("segments")) {
            for (const auto& sv : tobj.at("segments").as_array()) {
                const auto& so = sv.as_object();
                SegmentEntry seg;
                seg.filename = so.at("filename").as_string();
                seg.row_count = static_cast<uint64_t>(so.at("row_count").as_int());
                seg.num_row_groups = static_cast<uint32_t>(so.at("num_row_groups").as_int());
                seg.raw_bytes = static_cast<uint64_t>(so.at("raw_bytes").as_int());
                seg.compressed_bytes = static_cast<uint64_t>(so.at("compressed_bytes").as_int());
                if (so.contains("codecs")) {
                    for (const auto& cn : so.at("codecs").as_array()) {
                        seg.codecs.push_back(cn.as_string());
                    }
                }
                meta.segments.push_back(std::move(seg));
            }
        }
        tables_.emplace(name, std::move(meta));
    }
}

}  // namespace chronovec
