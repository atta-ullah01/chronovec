#pragma once

#include "core/types.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <string_view>

namespace chronovec {

// Encodes an 8-byte big-endian lexicographical prefix into uint64_t.
inline uint64_t encode_string_prefix8(std::string_view s) noexcept {
    uint64_t out = 0;
    size_t n = std::min<size_t>(s.size(), 8);
    for (size_t i = 0; i < n; ++i) {
        out |= static_cast<uint64_t>(static_cast<uint8_t>(s[i])) << ((7 - i) * 8);
    }
    return out;
}

struct ZoneMap {
    ColumnType type = ColumnType::INT64;
    uint64_t min_val_bits = 0;
    uint64_t max_val_bits = 0;
    uint32_t row_count = 0;
    uint32_t null_count = 0;
    bool is_sorted = false;
    bool has_non_null = false;
    bool has_nan_or_nul = false;  // Disables unsafe range pruning on NaN or embedded NUL.

    void reset(ColumnType t) noexcept {
        type = t;
        min_val_bits = 0;
        max_val_bits = 0;
        row_count = 0;
        null_count = 0;
        is_sorted = true;
        has_non_null = false;
        has_nan_or_nul = false;
    }

    static double normalize_double(double v) noexcept {
        return (v == 0.0) ? 0.0 : v;  // canonicalize -0.0 -> +0.0
    }

    int64_t min_i64() const noexcept { return std::bit_cast<int64_t>(min_val_bits); }
    int64_t max_i64() const noexcept { return std::bit_cast<int64_t>(max_val_bits); }
    double min_f64() const noexcept { return std::bit_cast<double>(min_val_bits); }
    double max_f64() const noexcept { return std::bit_cast<double>(max_val_bits); }
    bool min_bool() const noexcept { return min_val_bits != 0; }
    bool max_bool() const noexcept { return max_val_bits != 0; }

    void update_null() noexcept {
        ++row_count;
        ++null_count;
    }

    void update_i64(int64_t v) noexcept {
        ++row_count;
        if (!has_non_null) {
            min_val_bits = std::bit_cast<uint64_t>(v);
            max_val_bits = std::bit_cast<uint64_t>(v);
            has_non_null = true;
            prev_i64_ = v;
            return;
        }
        if (v < prev_i64_) is_sorted = false;
        prev_i64_ = v;
        if (v < min_i64()) min_val_bits = std::bit_cast<uint64_t>(v);
        if (v > max_i64()) max_val_bits = std::bit_cast<uint64_t>(v);
    }

    void update_f64(double raw) noexcept {
        ++row_count;
        if (std::isnan(raw)) {
            has_nan_or_nul = true;
            is_sorted = false;
            return;
        }
        double v = normalize_double(raw);
        if (!has_non_null) {
            min_val_bits = std::bit_cast<uint64_t>(v);
            max_val_bits = std::bit_cast<uint64_t>(v);
            has_non_null = true;
            prev_f64_ = v;
            return;
        }
        if (v < prev_f64_) is_sorted = false;
        prev_f64_ = v;
        if (v < min_f64()) min_val_bits = std::bit_cast<uint64_t>(v);
        if (v > max_f64()) max_val_bits = std::bit_cast<uint64_t>(v);
    }

    void update_bool(bool v) noexcept {
        ++row_count;
        uint64_t b = v ? 1ULL : 0ULL;
        if (!has_non_null) {
            min_val_bits = b;
            max_val_bits = b;
            has_non_null = true;
            prev_i64_ = static_cast<int64_t>(b);
            return;
        }
        if (static_cast<int64_t>(b) < prev_i64_) is_sorted = false;
        prev_i64_ = static_cast<int64_t>(b);
        if (b < min_val_bits) min_val_bits = b;
        if (b > max_val_bits) max_val_bits = b;
    }

    void update_string(std::string_view s) {
        ++row_count;
        if (s.find('\0') != std::string_view::npos) {
            has_nan_or_nul = true;
        }
        uint64_t p = encode_string_prefix8(s);
        if (!has_non_null) {
            min_val_bits = p;
            max_val_bits = p;
            min_str_ = std::string(s);
            max_str_ = std::string(s);
            prev_str_ = std::string(s);
            has_non_null = true;
            return;
        }
        if (s < prev_str_) is_sorted = false;
        prev_str_.assign(s);
        if (s < min_str_) {
            min_str_.assign(s);
            min_val_bits = p;
        }
        if (s > max_str_) {
            max_str_.assign(s);
            max_val_bits = p;
        }
    }

    // Returns true if the entire RowGroup can be skipped for `col <op> literal`.
    enum class CmpOp { EQ, NE, LT, LE, GT, GE };

    bool can_prune(CmpOp op, const Value& lit) const noexcept {
        if (lit.is_null) return true;  // SQL three-valued comparison with NULL is never TRUE
        if (row_count == 0 || null_count == row_count || !has_non_null) return true;
        if (has_nan_or_nul) return false;

        switch (type) {
            case ColumnType::INT64:
            case ColumnType::TIMESTAMP_NS: {
                int64_t v = lit.i64;
                int64_t lo = min_i64();
                int64_t hi = max_i64();
                switch (op) {
                    case CmpOp::EQ: return v < lo || v > hi;
                    case CmpOp::NE: return lo == hi && v == lo && null_count == 0;
                    case CmpOp::LT: return lo >= v;
                    case CmpOp::LE: return lo > v;
                    case CmpOp::GT: return hi <= v;
                    case CmpOp::GE: return hi < v;
                }
                break;
            }
            case ColumnType::FLOAT64: {
                double v = (lit.type == ColumnType::FLOAT64) ? lit.f64 : lit.as_double();
                if (std::isnan(v)) return true;
                v = normalize_double(v);
                double lo = min_f64();
                double hi = max_f64();
                switch (op) {
                    case CmpOp::EQ: return v < lo || v > hi;
                    case CmpOp::NE: return lo == hi && v == lo && null_count == 0;
                    case CmpOp::LT: return lo >= v;
                    case CmpOp::LE: return lo > v;
                    case CmpOp::GT: return hi <= v;
                    case CmpOp::GE: return hi < v;
                }
                break;
            }
            case ColumnType::BOOL: {
                uint64_t v = lit.b ? 1ULL : 0ULL;
                uint64_t lo = min_val_bits;
                uint64_t hi = max_val_bits;
                switch (op) {
                    case CmpOp::EQ: return v < lo || v > hi;
                    case CmpOp::NE: return lo == hi && v == lo && null_count == 0;
                    case CmpOp::LT: return lo >= v;
                    case CmpOp::LE: return lo > v;
                    case CmpOp::GT: return hi <= v;
                    case CmpOp::GE: return hi < v;
                }
                break;
            }
            case ColumnType::STRING:
                return can_prune_string(op, lit.str);
        }
        return false;
    }

    bool can_prune_string(CmpOp op, std::string_view lit) const noexcept {
        if (row_count == 0 || null_count == row_count || !has_non_null) return true;
        if (has_nan_or_nul || lit.find('\0') != std::string_view::npos) return false;
        uint64_t vp = encode_string_prefix8(lit);
        uint64_t lo = min_val_bits;
        uint64_t hi = max_val_bits;
        switch (op) {
            case CmpOp::EQ: return vp < lo || vp > hi;
            case CmpOp::LT:
            case CmpOp::LE: return lo > vp;
            case CmpOp::GT:
            case CmpOp::GE: return hi < vp;
            case CmpOp::NE: return false;
        }
        return false;
    }

private:
    int64_t prev_i64_ = 0;
    double prev_f64_ = 0.0;
    std::string min_str_;
    std::string max_str_;
    std::string prev_str_;
};

}  // namespace chronovec
