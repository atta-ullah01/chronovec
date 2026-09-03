#pragma once

#include "core/types.hpp"

#include <array>
#include <bit>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace chronovec {

// 64-byte aligned allocator for SIMD-friendly vector buffers.
template <typename T>
struct AlignedAllocator {
    using value_type = T;
    static constexpr std::size_t Alignment = CACHE_LINE_BYTES;
    static_assert(Alignment >= alignof(T) && (Alignment & (Alignment - 1)) == 0);

    AlignedAllocator() noexcept = default;
    template <typename U>
    AlignedAllocator(const AlignedAllocator<U>&) noexcept {}

    T* allocate(std::size_t n) {
        if (n == 0) return nullptr;
        std::size_t bytes = n * sizeof(T);
        std::size_t aligned_bytes = (bytes + Alignment - 1) & ~(Alignment - 1);
        void* p = ::operator new(aligned_bytes, std::align_val_t(Alignment));
        return static_cast<T*>(p);
    }

    void deallocate(T* p, std::size_t) noexcept {
        ::operator delete(p, std::align_val_t(Alignment));
    }

    template <typename U>
    bool operator==(const AlignedAllocator<U>&) const noexcept {
        return true;
    }
};

template <typename T>
using AlignedVector = std::vector<T, AlignedAllocator<T>>;

// 2048-bit null bitmap: 32 x uint64_t = 256 bytes.
// Bit = 1 means valid (non-null); bit = 0 means null.
struct ValidityBitmap {
    static constexpr size_t NUM_WORDS = VECTOR_SIZE / 64;

    alignas(64) std::array<uint64_t, NUM_WORDS> words{};
    bool all_valid = true;

    ValidityBitmap() noexcept { reset_all_valid(); }

    void reset_all_valid() noexcept {
        words.fill(~uint64_t{0});
        all_valid = true;
    }

    void reset_all_null() noexcept {
        words.fill(0);
        all_valid = false;
    }

    bool is_valid(uint32_t row) const noexcept {
        if (all_valid) return true;
        return (words[row >> 6] >> (row & 63)) & 1ULL;
    }

    bool is_null(uint32_t row) const noexcept { return !is_valid(row); }

    void set_valid(uint32_t row) noexcept {
        if (all_valid) return;
        words[row >> 6] |= (uint64_t{1} << (row & 63));
    }

    void set_null(uint32_t row) noexcept {
        if (all_valid) {
            words.fill(~uint64_t{0});
            all_valid = false;
        }
        words[row >> 6] &= ~(uint64_t{1} << (row & 63));
    }

    void set(uint32_t row, bool valid) noexcept {
        if (valid) {
            set_valid(row);
        } else {
            set_null(row);
        }
    }

    uint32_t count_valid(uint32_t n) const noexcept {
        if (all_valid) return n;
        uint32_t full_words = n >> 6;
        uint32_t total = 0;
        for (uint32_t w = 0; w < full_words; ++w) {
            total += static_cast<uint32_t>(std::popcount(words[w]));
        }
        uint32_t rem = n & 63;
        if (rem != 0) {
            uint64_t mask = (uint64_t{1} << rem) - 1ULL;
            total += static_cast<uint32_t>(std::popcount(words[full_words] & mask));
        }
        return total;
    }

    bool check_all_valid(uint32_t n) const noexcept {
        if (all_valid) return true;
        return count_valid(n) == n;
    }
};

// Zero-copy selection vector for late materialization across Filter -> Project -> Agg.
struct alignas(64) SelectionVector {
    bool is_identity = true;
    uint16_t count = 0;
    std::array<uint16_t, VECTOR_SIZE> idx{};

    uint16_t row_at(uint16_t pos) const noexcept {
        return is_identity ? pos : idx[pos];
    }

    void set_identity(uint16_t n) noexcept {
        is_identity = true;
        count = n;
    }

    void reset() noexcept {
        is_identity = true;
        count = 0;
    }
};

// Contiguous UTF-8 arena + offsets[0..N] for cache-friendly string storage.
struct StringArena {
    std::vector<char> data;
    std::vector<uint32_t> offsets{0};

    void clear() noexcept {
        data.clear();
        offsets.clear();
        offsets.push_back(0);
    }

    void reserve(size_t rows, size_t bytes) {
        offsets.reserve(rows + 1);
        data.reserve(bytes);
    }

    uint32_t append(std::string_view sv) {
        uint32_t idx = static_cast<uint32_t>(offsets.size() - 1);
        data.insert(data.end(), sv.begin(), sv.end());
        offsets.push_back(static_cast<uint32_t>(data.size()));
        return idx;
    }

    void set_at(uint32_t row, std::string_view sv) {
        // Sequential population helper: assumes rows are filled in order [0..N-1].
        if (row + 1 == offsets.size()) {
            data.insert(data.end(), sv.begin(), sv.end());
            offsets.push_back(static_cast<uint32_t>(data.size()));
        } else if (row + 1 < offsets.size() && row == offsets.size() - 2) {
            uint32_t start = offsets[row];
            data.resize(start);
            data.insert(data.end(), sv.begin(), sv.end());
            offsets[row + 1] = static_cast<uint32_t>(data.size());
        } else {
            throw std::logic_error("StringArena::set_at requires sequential writes");
        }
    }

    std::string_view get(uint32_t row) const noexcept {
        uint32_t start = offsets[row];
        uint32_t end = offsets[row + 1];
        return std::string_view(data.data() + start, end - start);
    }

    size_t row_count() const noexcept {
        return offsets.empty() ? 0 : offsets.size() - 1;
    }
};

struct ColumnVector {
    ColumnType type = ColumnType::INT64;
    ValidityBitmap validity;

    AlignedVector<int64_t> i64_data;
    AlignedVector<double> f64_data;
    AlignedVector<uint8_t> bool_data;
    StringArena str_data;

    // Optional dictionary representation for zero-materialization predicate evaluation.
    bool is_dict_encoded = false;
    AlignedVector<uint32_t> dict_codes;
    std::shared_ptr<const std::vector<std::string>> dict_strings;
    std::shared_ptr<const std::vector<int64_t>> dict_i64;

    ColumnVector() = default;
    explicit ColumnVector(ColumnType t, uint32_t capacity = VECTOR_SIZE) : type(t) {
        allocate(capacity);
    }

    void allocate(uint32_t capacity = VECTOR_SIZE) {
        validity.reset_all_valid();
        is_dict_encoded = false;
        dict_codes.clear();
        dict_strings.reset();
        dict_i64.reset();
        switch (type) {
            case ColumnType::INT64:
            case ColumnType::TIMESTAMP_NS:
                i64_data.assign(capacity, 0);
                f64_data.clear();
                bool_data.clear();
                str_data.clear();
                break;
            case ColumnType::FLOAT64:
                f64_data.assign(capacity, 0.0);
                i64_data.clear();
                bool_data.clear();
                str_data.clear();
                break;
            case ColumnType::BOOL:
                bool_data.assign(capacity, 0);
                i64_data.clear();
                f64_data.clear();
                str_data.clear();
                break;
            case ColumnType::STRING:
                str_data.clear();
                i64_data.clear();
                f64_data.clear();
                bool_data.clear();
                break;
        }
    }

    void reset(uint32_t capacity = VECTOR_SIZE) {
        validity.reset_all_valid();
        is_dict_encoded = false;
        dict_codes.clear();
        dict_strings.reset();
        dict_i64.reset();
        if (type == ColumnType::STRING) {
            str_data.clear();
        } else if (type == ColumnType::INT64 || type == ColumnType::TIMESTAMP_NS) {
            if (i64_data.size() < capacity) i64_data.resize(capacity, 0);
        } else if (type == ColumnType::FLOAT64) {
            if (f64_data.size() < capacity) f64_data.resize(capacity, 0.0);
        } else if (type == ColumnType::BOOL) {
            if (bool_data.size() < capacity) bool_data.resize(capacity, 0);
        }
    }

    std::string_view get_string(uint32_t row) const noexcept {
        if (is_dict_encoded && dict_strings) {
            return (*dict_strings)[dict_codes[row]];
        }
        return str_data.get(row);
    }

    int64_t get_i64(uint32_t row) const noexcept {
        if (is_dict_encoded && dict_i64) {
            return (*dict_i64)[dict_codes[row]];
        }
        return i64_data[row];
    }

    void materialize_dict() {
        if (!is_dict_encoded) return;
        uint32_t n = static_cast<uint32_t>(dict_codes.size());
        if (type == ColumnType::STRING && dict_strings) {
            str_data.clear();
            str_data.reserve(n, n * 8);
            for (uint32_t i = 0; i < n; ++i) {
                if (validity.is_valid(i)) {
                    str_data.append((*dict_strings)[dict_codes[i]]);
                } else {
                    str_data.append({});
                }
            }
        } else if ((type == ColumnType::INT64 || type == ColumnType::TIMESTAMP_NS) && dict_i64) {
            i64_data.resize(n);
            for (uint32_t i = 0; i < n; ++i) {
                i64_data[i] = validity.is_valid(i) ? (*dict_i64)[dict_codes[i]] : 0;
            }
        }
        is_dict_encoded = false;
        dict_codes.clear();
        dict_strings.reset();
        dict_i64.reset();
    }

    Value get_value(uint32_t row) const {
        if (validity.is_null(row)) return Value::make_null(type);
        switch (type) {
            case ColumnType::INT64: return Value::make_i64(get_i64(row), ColumnType::INT64);
            case ColumnType::TIMESTAMP_NS: return Value::make_ts(get_i64(row));
            case ColumnType::FLOAT64: return Value::make_f64(f64_data[row]);
            case ColumnType::BOOL: return Value::make_bool(bool_data[row] != 0);
            case ColumnType::STRING: return Value::make_str(std::string(get_string(row)));
        }
        return Value::make_null(type);
    }
};

struct VectorBatch {
    std::vector<ColumnVector> columns;
    SelectionVector sel;
    uint16_t raw_count = 0;

    VectorBatch() = default;
    explicit VectorBatch(const TableSchema& schema, uint32_t capacity = VECTOR_SIZE) {
        init_from_schema(schema, capacity);
    }

    void init_from_schema(const TableSchema& schema, uint32_t capacity = VECTOR_SIZE) {
        columns.clear();
        columns.reserve(schema.columns.size());
        for (const auto& col : schema.columns) {
            columns.emplace_back(col.type, capacity);
        }
        sel.reset();
        raw_count = 0;
    }

    void reset(uint32_t capacity = VECTOR_SIZE) {
        for (auto& col : columns) col.reset(capacity);
        sel.reset();
        raw_count = 0;
    }

    uint16_t active_count() const noexcept { return sel.count; }
};

}  // namespace chronovec
