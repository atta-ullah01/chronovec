#include "core/storage/cvec_writer.hpp"

#include "core/compression/codec.hpp"
#include "core/storage/crc32.hpp"

#include <bit>
#include <stdexcept>
#include <unistd.h>

namespace chronovec {

namespace {

template <typename T>
void write_pod(std::vector<uint8_t>& dst, T val) {
    const uint8_t* p = reinterpret_cast<const uint8_t*>(&val);
    dst.insert(dst.end(), p, p + sizeof(T));
}

void write_string(std::vector<uint8_t>& dst, std::string_view sv) {
    write_pod<uint32_t>(dst, static_cast<uint32_t>(sv.size()));
    dst.insert(dst.end(), sv.begin(), sv.end());
}

}  // namespace

CvecWriter::CvecWriter(std::filesystem::path path, TableSchema schema, uint32_t row_group_size)
    : final_path_(std::move(path)),
      temp_path_(final_path_.string() + ".tmp"),
      schema_(std::move(schema)),
      row_group_size_(row_group_size == 0 ? DEFAULT_ROW_GROUP_SIZE : row_group_size) {
    if (schema_.columns.empty()) {
        throw std::invalid_argument("TableSchema must have at least one column");
    }
    if (!final_path_.parent_path().empty()) {
        std::filesystem::create_directories(final_path_.parent_path());
    }
    out_.open(temp_path_, std::ios::binary | std::ios::trunc);
    if (!out_) {
        throw std::runtime_error("Failed to open .cvec file for writing: " + temp_path_.string());
    }

    // Reserve 32-byte file header at offset 0; written cleanly on finalize().
    CvecFileHeader placeholder{};
    out_.write(reinterpret_cast<const char*>(&placeholder), sizeof(placeholder));

    buffers_.reserve(schema_.columns.size());
    for (const auto& col : schema_.columns) {
        buffers_.emplace_back(col.type);
    }
    stats_.path = final_path_.string();
}

CvecWriter::~CvecWriter() {
    if (!finalized_ && out_.is_open()) {
        out_.close();
        std::error_code ec;
        std::filesystem::remove(temp_path_, ec);
    }
}

void CvecWriter::set_valid_bit(std::vector<uint8_t>& bits, uint32_t row_idx, bool is_valid) {
    size_t word_idx = row_idx >> 3;
    if (word_idx >= bits.size()) {
        bits.resize(word_idx + 1, 0);
    }
    uint8_t mask = static_cast<uint8_t>(1U << (row_idx & 7U));
    if (is_valid) {
        bits[word_idx] |= mask;
    } else {
        bits[word_idx] &= static_cast<uint8_t>(~mask);
    }
}

bool CvecWriter::get_valid_bit(const std::vector<uint8_t>& bits, uint32_t row_idx) const noexcept {
    size_t byte_idx = row_idx >> 3;
    if (byte_idx >= bits.size()) return false;
    return (bits[byte_idx] >> (row_idx & 7U)) & 1U;
}

void CvecWriter::append_row_from_batch(const VectorBatch& batch, uint16_t src_row) {
    for (size_t c = 0; c < schema_.columns.size(); ++c) {
        const auto& src_col = batch.columns[c];
        auto& dst = buffers_[c];
        bool valid = src_col.validity.is_valid(src_row);
        set_valid_bit(dst.valid_bits, buffered_rows_, valid);

        if (!valid) {
            dst.zonemap.update_null();
            switch (dst.type) {
                case ColumnType::INT64:
                case ColumnType::TIMESTAMP_NS:
                    dst.i64_vals.push_back(0);
                    break;
                case ColumnType::FLOAT64:
                    dst.f64_vals.push_back(0.0);
                    break;
                case ColumnType::BOOL:
                    dst.bool_vals.push_back(0);
                    break;
                case ColumnType::STRING:
                    dst.str_vals.append("");
                    break;
            }
            continue;
        }

        switch (dst.type) {
            case ColumnType::INT64:
            case ColumnType::TIMESTAMP_NS: {
                int64_t v = src_col.get_i64(src_row);
                dst.i64_vals.push_back(v);
                dst.zonemap.update_i64(v);
                break;
            }
            case ColumnType::FLOAT64: {
                double v = src_col.f64_data[src_row];
                dst.f64_vals.push_back(v);
                dst.zonemap.update_f64(v);
                break;
            }
            case ColumnType::BOOL: {
                uint8_t v = src_col.bool_data[src_row] ? 1 : 0;
                dst.bool_vals.push_back(v);
                dst.zonemap.update_bool(v != 0);
                break;
            }
            case ColumnType::STRING: {
                std::string_view sv = src_col.get_string(src_row);
                dst.str_vals.append(sv);
                dst.zonemap.update_string(sv);
                break;
            }
        }
    }
    ++buffered_rows_;
    if (buffered_rows_ >= row_group_size_) {
        flush_row_group();
    }
}

void CvecWriter::append_batch(const VectorBatch& batch) {
    if (finalized_) {
        throw std::logic_error("Cannot append to finalized CvecWriter");
    }
    if (batch.columns.size() != schema_.columns.size()) {
        throw std::invalid_argument("VectorBatch column count does not match TableSchema");
    }
    uint16_t active = batch.sel.count;
    for (uint16_t pos = 0; pos < active; ++pos) {
        uint16_t src_row = batch.sel.row_at(pos);
        append_row_from_batch(batch, src_row);
    }
}

void CvecWriter::flush_row_group() {
    if (buffered_rows_ == 0) return;

    RowGroupMeta rg_meta;
    rg_meta.row_group_idx = static_cast<uint32_t>(row_groups_.size());
    rg_meta.row_count = buffered_rows_;
    rg_meta.chunks.resize(schema_.columns.size());
    stats_.last_codecs.resize(schema_.columns.size());

    std::vector<uint8_t> payload;
    std::vector<uint8_t> validity_buf;

    for (size_t c = 0; c < schema_.columns.size(); ++c) {
        auto& buf = buffers_[c];
        const bool has_nulls = buf.zonemap.null_count > 0;
        payload.clear();
        validity_buf.clear();

        if (has_nulls) {
            size_t num_words = (buffered_rows_ + 63) / 64;
            validity_buf.assign(num_words * sizeof(uint64_t), 0);
            std::vector<uint64_t> words(num_words, 0);
            for (uint32_t r = 0; r < buffered_rows_; ++r) {
                if (get_valid_bit(buf.valid_bits, r)) {
                    words[r >> 6] |= (uint64_t{1} << (r & 63));
                }
            }
            std::memcpy(validity_buf.data(), words.data(), validity_buf.size());
        }

        CodecId codec = CodecId::PLAIN;
        uint64_t raw_bytes = 0;

        switch (buf.type) {
            case ColumnType::INT64:
            case ColumnType::TIMESTAMP_NS: {
                raw_bytes = static_cast<uint64_t>(buffered_rows_) * sizeof(int64_t);
                codec = compression::select_numeric_codec(buf.type, buf.i64_vals.data(),
                                                          buffered_rows_, buf.zonemap.is_sorted);
                if (codec == CodecId::RLE) {
                    compression::encode_rle_fixed(buf.i64_vals.data(), buffered_rows_, payload);
                } else if (codec == CodecId::DELTA_BITPACK) {
                    compression::encode_delta_bitpack(buf.i64_vals.data(), buffered_rows_, payload);
                } else if (codec == CodecId::DICT) {
                    compression::encode_dict_i64(buf.i64_vals.data(), buffered_rows_, payload);
                } else {
                    compression::encode_plain_fixed(buf.i64_vals.data(), buffered_rows_,
                                                    sizeof(int64_t), payload);
                }
                break;
            }
            case ColumnType::FLOAT64: {
                raw_bytes = static_cast<uint64_t>(buffered_rows_) * sizeof(double);
                codec = compression::select_numeric_codec(buf.type, buf.f64_vals.data(),
                                                          buffered_rows_, buf.zonemap.is_sorted);
                if (codec == CodecId::RLE) {
                    compression::encode_rle_fixed(buf.f64_vals.data(), buffered_rows_, payload);
                } else {
                    codec = CodecId::PLAIN;
                    compression::encode_plain_fixed(buf.f64_vals.data(), buffered_rows_,
                                                    sizeof(double), payload);
                }
                break;
            }
            case ColumnType::BOOL: {
                raw_bytes = static_cast<uint64_t>(buffered_rows_) * sizeof(uint8_t);
                codec = compression::select_numeric_codec(buf.type, buf.bool_vals.data(),
                                                          buffered_rows_, buf.zonemap.is_sorted);
                if (codec == CodecId::RLE) {
                    compression::encode_rle_fixed(buf.bool_vals.data(), buffered_rows_, payload);
                } else {
                    codec = CodecId::PLAIN;
                    compression::encode_plain_fixed(buf.bool_vals.data(), buffered_rows_,
                                                    sizeof(uint8_t), payload);
                }
                break;
            }
            case ColumnType::STRING: {
                raw_bytes = buf.str_vals.data.size() +
                            static_cast<uint64_t>(buffered_rows_) * sizeof(uint32_t);
                codec = compression::select_string_codec(buf.str_vals, buffered_rows_);
                if (codec == CodecId::RLE) {
                    compression::encode_rle_strings(buf.str_vals, buffered_rows_, payload);
                } else if (codec == CodecId::DICT) {
                    compression::encode_dict_strings(buf.str_vals, buffered_rows_, payload);
                } else {
                    codec = CodecId::PLAIN;
                    compression::encode_plain_strings(buf.str_vals, buffered_rows_, payload);
                }
                break;
            }
        }

        uint32_t crc = 0;
        if (!validity_buf.empty()) {
            crc = crc32_update(crc, validity_buf.data(), validity_buf.size());
        }
        if (!payload.empty()) {
            crc = crc32_update(crc, payload.data(), payload.size());
        }

        uint8_t flags = 0;
        if (buf.zonemap.is_sorted) flags |= CHUNK_FLAG_IS_SORTED;
        if (has_nulls) flags |= CHUNK_FLAG_HAS_NULLS;
        if (buf.zonemap.has_nan_or_nul) flags |= CHUNK_FLAG_HAS_NAN_OR_NUL;

        CvecChunkHeader ch{};
        ch.col_id = static_cast<uint16_t>(c);
        ch.type_tag = static_cast<uint8_t>(buf.type);
        ch.codec_id = static_cast<uint8_t>(codec);
        ch.flags = flags;
        ch.row_count = buffered_rows_;
        ch.null_count = buf.zonemap.null_count;
        ch.min_val_bits = buf.zonemap.min_val_bits;
        ch.max_val_bits = buf.zonemap.max_val_bits;
        ch.raw_bytes = raw_bytes;
        ch.compressed_bytes = static_cast<uint64_t>(payload.size());
        ch.payload_crc32 = crc;

        uint64_t chunk_off = static_cast<uint64_t>(out_.tellp());
        out_.write(reinterpret_cast<const char*>(&ch), sizeof(ch));
        uint64_t payload_off = static_cast<uint64_t>(out_.tellp());
        if (!validity_buf.empty()) {
            out_.write(reinterpret_cast<const char*>(validity_buf.data()),
                       static_cast<std::streamsize>(validity_buf.size()));
        }
        if (!payload.empty()) {
            out_.write(reinterpret_cast<const char*>(payload.data()),
                       static_cast<std::streamsize>(payload.size()));
        }

        auto& cm = rg_meta.chunks[c];
        cm.header = ch;
        cm.chunk_file_offset = chunk_off;
        cm.payload_file_offset = payload_off;
        cm.validity_bytes = validity_buf.size();
        cm.zonemap = buf.zonemap;

        stats_.raw_bytes += raw_bytes;
        stats_.compressed_bytes += validity_buf.size() + payload.size();
        stats_.last_codecs[c] = codec;

        buf.reset();
    }

    stats_.total_rows += buffered_rows_;
    row_groups_.push_back(std::move(rg_meta));
    stats_.num_row_groups = static_cast<uint32_t>(row_groups_.size());
    buffered_rows_ = 0;
}

SegmentStats CvecWriter::finalize() {
    if (finalized_) return stats_;
    flush_row_group();

    uint64_t footer_offset = static_cast<uint64_t>(out_.tellp());

    // Serialize Footer:
    // [u32 num_cols] { [str name][u8 type][u8 nullable] }
    // [u32 num_row_groups] {
    //   [u32 row_count]
    //   for each col: [CvecChunkHeader][u64 chunk_off][u64 payload_off][u64 validity_bytes]
    //                 [u8 has_non_null][u8 has_nan_or_nul]
    // }
    std::vector<uint8_t> footer;
    write_pod<uint32_t>(footer, static_cast<uint32_t>(schema_.columns.size()));
    for (const auto& col : schema_.columns) {
        write_string(footer, col.name);
        write_pod<uint8_t>(footer, static_cast<uint8_t>(col.type));
        write_pod<uint8_t>(footer, col.nullable ? 1 : 0);
    }

    write_pod<uint32_t>(footer, static_cast<uint32_t>(row_groups_.size()));
    for (const auto& rg : row_groups_) {
        write_pod<uint32_t>(footer, rg.row_count);
        for (const auto& cm : rg.chunks) {
            write_pod<CvecChunkHeader>(footer, cm.header);
            write_pod<uint64_t>(footer, cm.chunk_file_offset);
            write_pod<uint64_t>(footer, cm.payload_file_offset);
            write_pod<uint64_t>(footer, cm.validity_bytes);
            write_pod<uint8_t>(footer, cm.zonemap.has_non_null ? 1 : 0);
            write_pod<uint8_t>(footer, cm.zonemap.has_nan_or_nul ? 1 : 0);
        }
    }

    uint32_t footer_crc = crc32(footer.data(), footer.size());
    write_pod<uint32_t>(footer, footer_crc);
    out_.write(reinterpret_cast<const char*>(footer.data()),
               static_cast<std::streamsize>(footer.size()));

    // Write final 32-byte FileHeader at offset 0.
    CvecFileHeader hdr{};
    std::memcpy(hdr.magic, CVEC_MAGIC.data(), CVEC_MAGIC.size());
    hdr.version = CVEC_FORMAT_VERSION;
    hdr.row_group_size = row_group_size_;
    hdr.num_row_groups = static_cast<uint32_t>(row_groups_.size());
    hdr.footer_offset = footer_offset;
    hdr.header_crc32 = crc32(&hdr, offsetof(CvecFileHeader, header_crc32));

    out_.seekp(0, std::ios::beg);
    out_.write(reinterpret_cast<const char*>(&hdr), sizeof(hdr));
    out_.flush();
    if (!out_) {
        throw std::runtime_error("I/O failure while finalizing .cvec file: " + temp_path_.string());
    }
    out_.close();

    std::filesystem::rename(temp_path_, final_path_);
    finalized_ = true;
    return stats_;
}

}  // namespace chronovec
