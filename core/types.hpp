#pragma once

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace chronovec {

inline constexpr uint32_t VECTOR_SIZE = 2048;
inline constexpr uint32_t DEFAULT_ROW_GROUP_SIZE = 65536;
inline constexpr uint32_t CACHE_LINE_BYTES = 64;

enum class ColumnType : uint8_t {
    INT64 = 0,
    FLOAT64 = 1,
    TIMESTAMP_NS = 2,
    BOOL = 3,
    STRING = 4,
};

enum class CodecId : uint8_t {
    PLAIN = 0,
    RLE = 1,
    DELTA_BITPACK = 2,
    DICT = 3,
};

inline std::string_view column_type_name(ColumnType t) noexcept {
    switch (t) {
        case ColumnType::INT64: return "INT64";
        case ColumnType::FLOAT64: return "FLOAT64";
        case ColumnType::TIMESTAMP_NS: return "TIMESTAMP_NS";
        case ColumnType::BOOL: return "BOOL";
        case ColumnType::STRING: return "STRING";
    }
    return "UNKNOWN";
}

inline ColumnType column_type_from_name(std::string_view name) {
    if (name == "INT64" || name == "int64" || name == "BIGINT") return ColumnType::INT64;
    if (name == "FLOAT64" || name == "float64" || name == "DOUBLE") return ColumnType::FLOAT64;
    if (name == "TIMESTAMP_NS" || name == "timestamp_ns" || name == "TIMESTAMP") return ColumnType::TIMESTAMP_NS;
    if (name == "BOOL" || name == "bool" || name == "BOOLEAN") return ColumnType::BOOL;
    if (name == "STRING" || name == "string" || name == "VARCHAR") return ColumnType::STRING;
    throw std::invalid_argument("Unknown column type: " + std::string(name));
}

inline std::string_view codec_name(CodecId c) noexcept {
    switch (c) {
        case CodecId::PLAIN: return "PLAIN";
        case CodecId::RLE: return "RLE";
        case CodecId::DELTA_BITPACK: return "DELTA_BITPACK";
        case CodecId::DICT: return "DICT";
    }
    return "UNKNOWN";
}

struct ColumnSchema {
    std::string name;
    ColumnType type = ColumnType::INT64;
    bool nullable = true;

    bool operator==(const ColumnSchema&) const = default;
};

struct TableSchema {
    std::vector<ColumnSchema> columns;

    int32_t find_column(std::string_view name) const noexcept {
        for (size_t i = 0; i < columns.size(); ++i) {
            if (columns[i].name == name) return static_cast<int32_t>(i);
        }
        return -1;
    }

    bool operator==(const TableSchema&) const = default;
};

struct Value {
    ColumnType type = ColumnType::INT64;
    bool is_null = true;
    int64_t i64 = 0;
    double f64 = 0.0;
    bool b = false;
    std::string str;

    static Value make_null(ColumnType t = ColumnType::INT64) {
        Value v;
        v.type = t;
        v.is_null = true;
        return v;
    }
    static Value make_i64(int64_t x, ColumnType t = ColumnType::INT64) {
        Value v;
        v.type = t;
        v.is_null = false;
        v.i64 = x;
        return v;
    }
    static Value make_ts(int64_t ns) { return make_i64(ns, ColumnType::TIMESTAMP_NS); }
    static Value make_f64(double x) {
        Value v;
        v.type = ColumnType::FLOAT64;
        v.is_null = false;
        v.f64 = x;
        return v;
    }
    static Value make_bool(bool x) {
        Value v;
        v.type = ColumnType::BOOL;
        v.is_null = false;
        v.b = x;
        return v;
    }
    static Value make_str(std::string s) {
        Value v;
        v.type = ColumnType::STRING;
        v.is_null = false;
        v.str = std::move(s);
        return v;
    }

    double as_double() const {
        if (type == ColumnType::FLOAT64) return f64;
        if (type == ColumnType::INT64 || type == ColumnType::TIMESTAMP_NS) return static_cast<double>(i64);
        if (type == ColumnType::BOOL) return b ? 1.0 : 0.0;
        return 0.0;
    }
};

// Parses duration literals like "100ms", "5s", "1m", "2h", "1d", "500us", "10ns".
inline int64_t parse_interval_ns(std::string_view raw) {
    size_t start = 0;
    while (start < raw.size() && std::isspace(static_cast<unsigned char>(raw[start]))) ++start;
    size_t end = raw.size();
    while (end > start && std::isspace(static_cast<unsigned char>(raw[end - 1]))) --end;
    std::string_view s = raw.substr(start, end - start);
    if (s.empty()) throw std::invalid_argument("Empty interval string");

    size_t pos = 0;
    while (pos < s.size() && (std::isdigit(static_cast<unsigned char>(s[pos])) || s[pos] == '+' || s[pos] == '-')) {
        ++pos;
    }
    if (pos == 0) throw std::invalid_argument("Invalid interval number: " + std::string(s));
    int64_t count = std::stoll(std::string(s.substr(0, pos)));
    if (count <= 0) throw std::invalid_argument("Interval must be positive: " + std::string(s));

    std::string unit;
    for (size_t i = pos; i < s.size(); ++i) {
        char c = static_cast<char>(std::tolower(static_cast<unsigned char>(s[i])));
        if (!std::isspace(static_cast<unsigned char>(c))) unit.push_back(c);
    }

    if (unit == "ns") return count;
    if (unit == "us" || unit == "microsecond" || unit == "microseconds") return count * 1'000LL;
    if (unit == "ms" || unit == "millisecond" || unit == "milliseconds") return count * 1'000'000LL;
    if (unit == "s" || unit == "sec" || unit == "second" || unit == "seconds") return count * 1'000'000'000LL;
    if (unit == "m" || unit == "min" || unit == "minute" || unit == "minutes") return count * 60LL * 1'000'000'000LL;
    if (unit == "h" || unit == "hr" || unit == "hour" || unit == "hours") return count * 3600LL * 1'000'000'000LL;
    if (unit == "d" || unit == "day" || unit == "days") return count * 86400LL * 1'000'000'000LL;
    throw std::invalid_argument("Unsupported interval unit: " + unit);
}

inline int64_t floor_div_i64(int64_t a, int64_t b) noexcept {
    int64_t q = a / b;
    int64_t r = a % b;
    if (r != 0 && ((r < 0) != (b < 0))) --q;
    return q;
}

inline int64_t time_bucket_ns(int64_t ts_ns, int64_t interval_ns) noexcept {
    return floor_div_i64(ts_ns, interval_ns) * interval_ns;
}

}  // namespace chronovec
