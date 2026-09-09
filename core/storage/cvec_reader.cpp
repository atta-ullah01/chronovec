#include "core/storage/cvec_reader.hpp"

#include "core/compression/delta_bitpack.hpp"
#include "core/compression/dict.hpp"
#include "core/compression/plain.hpp"
#include "core/compression/rle.hpp"
#include "core/storage/crc32.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <sys/stat.h>
#include <unistd.h>

namespace chronovec {

namespace {

template <typename T>
T read_buf_pod(const uint8_t* data, size_t size, size_t& off) {
    if (off + sizeof(T) > size) {
        throw std::runtime_error("Corrupt .cvec footer: unexpected EOF");
    }
    T val{};
    std::memcpy(&val, data + off, sizeof(T));
    off += sizeof(T);
    return val;
}

std::string read_buf_string(const uint8_t* data, size_t size, size_t& off) {
    uint32_t len = read_buf_pod<uint32_t>(data, size, off);
    if (off + len > size) {
        throw std::runtime_error("Corrupt .cvec footer string");
    }
    std::string s(reinterpret_cast<const char*>(data + off), len);
    off += len;
    return s;
}

}  // namespace

CvecReader::CvecReader(const std::filesystem::path& path) : path_(path.string()) {
    fd_ = ::open(path_.c_str(), O_RDONLY);
    if (fd_ < 0) {
        throw std::runtime_error("Failed to open .cvec file: " + path_ + " (" + std::strerror(errno) + ")");
    }
    struct stat st{};
    if (::fstat(fd_, &st) != 0) {
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error("fstat failed on .cvec file: " + path_);
    }
    file_size_ = static_cast<uint64_t>(st.st_size);
    if (file_size_ < CVEC_FILE_HEADER_SIZE + sizeof(uint32_t)) {
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error("File too small to be valid .cvec: " + path_);
    }

    pread_exact(0, &header_, sizeof(header_));
    if (std::memcmp(header_.magic, CVEC_MAGIC.data(), CVEC_MAGIC.size()) != 0) {
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error("Invalid .cvec magic header: " + path_);
    }
    uint32_t expected_hdr_crc = crc32(&header_, offsetof(CvecFileHeader, header_crc32));
    if (header_.header_crc32 != expected_hdr_crc) {
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error("Header CRC32 mismatch in .cvec: " + path_);
    }
    if (header_.version != CVEC_FORMAT_VERSION) {
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error("Unsupported .cvec version");
    }
    if (header_.footer_offset < CVEC_FILE_HEADER_SIZE ||
        header_.footer_offset + sizeof(uint32_t) > file_size_) {
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error("Invalid footer offset in .cvec: " + path_);
    }

    size_t footer_total = static_cast<size_t>(file_size_ - header_.footer_offset);
    std::vector<uint8_t> footer(footer_total);
    pread_exact(header_.footer_offset, footer.data(), footer_total);

    size_t body_len = footer_total - sizeof(uint32_t);
    uint32_t stored_footer_crc = 0;
    std::memcpy(&stored_footer_crc, footer.data() + body_len, sizeof(uint32_t));
    uint32_t actual_footer_crc = crc32(footer.data(), body_len);
    if (stored_footer_crc != actual_footer_crc) {
        ::close(fd_);
        fd_ = -1;
        throw std::runtime_error("Footer CRC32 mismatch in .cvec: " + path_);
    }

    size_t off = 0;
    uint32_t num_cols = read_buf_pod<uint32_t>(footer.data(), body_len, off);
    schema_.columns.reserve(num_cols);
    for (uint32_t c = 0; c < num_cols; ++c) {
        ColumnSchema cs;
        cs.name = read_buf_string(footer.data(), body_len, off);
        cs.type = static_cast<ColumnType>(read_buf_pod<uint8_t>(footer.data(), body_len, off));
        cs.nullable = read_buf_pod<uint8_t>(footer.data(), body_len, off) != 0;
        schema_.columns.push_back(std::move(cs));
    }

    uint32_t num_rgs = read_buf_pod<uint32_t>(footer.data(), body_len, off);
    row_groups_.reserve(num_rgs);
    for (uint32_t r = 0; r < num_rgs; ++r) {
        RowGroupMeta rg;
        rg.row_group_idx = r;
        rg.row_count = read_buf_pod<uint32_t>(footer.data(), body_len, off);
        rg.chunks.resize(num_cols);
        for (uint32_t c = 0; c < num_cols; ++c) {
            auto& cm = rg.chunks[c];
            cm.header = read_buf_pod<CvecChunkHeader>(footer.data(), body_len, off);
            cm.chunk_file_offset = read_buf_pod<uint64_t>(footer.data(), body_len, off);
            cm.payload_file_offset = read_buf_pod<uint64_t>(footer.data(), body_len, off);
            cm.validity_bytes = read_buf_pod<uint64_t>(footer.data(), body_len, off);
            bool has_non_null = read_buf_pod<uint8_t>(footer.data(), body_len, off) != 0;
            bool has_nan_or_nul = read_buf_pod<uint8_t>(footer.data(), body_len, off) != 0;

            cm.zonemap.type = static_cast<ColumnType>(cm.header.type_tag);
            cm.zonemap.row_count = cm.header.row_count;
            cm.zonemap.null_count = cm.header.null_count;
            cm.zonemap.min_val_bits = cm.header.min_val_bits;
            cm.zonemap.max_val_bits = cm.header.max_val_bits;
            cm.zonemap.is_sorted = (cm.header.flags & CHUNK_FLAG_IS_SORTED) != 0;
            cm.zonemap.has_non_null = has_non_null;
            cm.zonemap.has_nan_or_nul = has_nan_or_nul;
        }
        row_groups_.push_back(std::move(rg));
    }
}

CvecReader::~CvecReader() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

void CvecReader::pread_exact(uint64_t offset, void* dst, size_t bytes) const {
    uint8_t* out = static_cast<uint8_t*>(dst);
    size_t done = 0;
    while (done < bytes) {
        ssize_t n = ::pread(fd_, out + done, bytes - done, static_cast<off_t>(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error("pread error on " + path_ + ": " + std::strerror(errno));
        }
        if (n == 0) {
            throw std::runtime_error("Unexpected EOF during pread on " + path_);
        }
        done += static_cast<size_t>(n);
    }
}

uint64_t CvecReader::total_rows() const noexcept {
    uint64_t total = 0;
    for (const auto& rg : row_groups_) total += rg.row_count;
    return total;
}

CvecReader::DecodedColumn CvecReader::read_column_chunk(uint32_t rg_idx, uint16_t col_idx) const {
    const auto& rg = row_groups_.at(rg_idx);
    const auto& cm = rg.chunks.at(col_idx);
    const auto& ch = cm.header;

    size_t total_chunk_bytes = static_cast<size_t>(cm.validity_bytes + ch.compressed_bytes);
    std::vector<uint8_t> raw(total_chunk_bytes);
    if (total_chunk_bytes > 0) {
        pread_exact(cm.payload_file_offset, raw.data(), total_chunk_bytes);
    }

    uint32_t actual_crc = crc32(raw.data(), raw.size());
    if (actual_crc != ch.payload_crc32) {
        throw std::runtime_error("ColumnChunk payload CRC32 mismatch in " + path_);
    }

    DecodedColumn out;
    out.type = static_cast<ColumnType>(ch.type_tag);
    out.row_count = ch.row_count;
    out.has_nulls = (ch.flags & CHUNK_FLAG_HAS_NULLS) != 0 && cm.validity_bytes > 0;
    if (out.has_nulls) {
        size_t num_words = static_cast<size_t>(cm.validity_bytes) / sizeof(uint64_t);
        out.valid_words.resize(num_words);
        std::memcpy(out.valid_words.data(), raw.data(), static_cast<size_t>(cm.validity_bytes));
    }

    const uint8_t* payload = raw.data() + cm.validity_bytes;
    size_t payload_bytes = static_cast<size_t>(ch.compressed_bytes);
    CodecId codec = static_cast<CodecId>(ch.codec_id);

    switch (out.type) {
        case ColumnType::INT64:
        case ColumnType::TIMESTAMP_NS: {
            if (codec == CodecId::DICT) {
                auto dict_vals = std::make_shared<std::vector<int64_t>>();
                compression::decode_dict_i64_meta(payload, payload_bytes, ch.row_count, *dict_vals,
                                                  out.dict_codes);
                out.is_dict_encoded = true;
                out.dict_i64 = std::move(dict_vals);
                out.i64_data.resize(ch.row_count);
                for (uint32_t i = 0; i < ch.row_count; ++i) {
                    out.i64_data[i] = (*out.dict_i64)[out.dict_codes[i]];
                }
            } else {
                out.i64_data.resize(ch.row_count);
                if (codec == CodecId::PLAIN) {
                    compression::decode_plain_fixed(payload, payload_bytes, ch.row_count,
                                                    sizeof(int64_t), out.i64_data.data());
                } else if (codec == CodecId::RLE) {
                    compression::decode_rle_fixed(payload, payload_bytes, ch.row_count,
                                                  out.i64_data.data());
                } else if (codec == CodecId::DELTA_BITPACK) {
                    compression::decode_delta_bitpack(payload, payload_bytes, ch.row_count,
                                                      out.i64_data.data());
                } else {
                    throw std::runtime_error("Unsupported codec for INT64/TIMESTAMP_NS");
                }
            }
            break;
        }
        case ColumnType::FLOAT64: {
            out.f64_data.resize(ch.row_count);
            if (codec == CodecId::PLAIN) {
                compression::decode_plain_fixed(payload, payload_bytes, ch.row_count,
                                                sizeof(double), out.f64_data.data());
            } else if (codec == CodecId::RLE) {
                compression::decode_rle_fixed(payload, payload_bytes, ch.row_count,
                                              out.f64_data.data());
            } else {
                throw std::runtime_error("Unsupported codec for FLOAT64");
            }
            break;
        }
        case ColumnType::BOOL: {
            out.bool_data.resize(ch.row_count);
            if (codec == CodecId::PLAIN) {
                compression::decode_plain_fixed(payload, payload_bytes, ch.row_count,
                                                sizeof(uint8_t), out.bool_data.data());
            } else if (codec == CodecId::RLE) {
                compression::decode_rle_fixed(payload, payload_bytes, ch.row_count,
                                              out.bool_data.data());
            } else {
                throw std::runtime_error("Unsupported codec for BOOL");
            }
            break;
        }
        case ColumnType::STRING: {
            if (codec == CodecId::DICT) {
                auto dict_vals = std::make_shared<std::vector<std::string>>();
                compression::decode_dict_strings_meta(payload, payload_bytes, ch.row_count,
                                                      *dict_vals, out.dict_codes);
                out.is_dict_encoded = true;
                out.dict_strings = std::move(dict_vals);
            } else if (codec == CodecId::RLE) {
                compression::decode_rle_strings(payload, payload_bytes, ch.row_count, out.str_data);
            } else if (codec == CodecId::PLAIN) {
                compression::decode_plain_strings(payload, payload_bytes, ch.row_count, out.str_data);
            } else {
                throw std::runtime_error("Unsupported codec for STRING");
            }
            break;
        }
    }

    return out;
}

void CvecReader::slice_into_vector(const DecodedColumn& decoded, uint32_t offset, uint16_t count,
                                   ColumnVector& out) {
    out.type = decoded.type;
    out.reset(count);

    if (!decoded.has_nulls) {
        out.validity.reset_all_valid();
    } else {
        out.validity.all_valid = false;
        out.validity.words.fill(0);
        for (uint16_t i = 0; i < count; ++i) {
            if (decoded.is_valid(offset + i)) {
                out.validity.words[i >> 6] |= (uint64_t{1} << (i & 63));
            }
        }
    }

    switch (decoded.type) {
        case ColumnType::INT64:
        case ColumnType::TIMESTAMP_NS: {
            if (decoded.is_dict_encoded) {
                out.is_dict_encoded = true;
                out.dict_i64 = decoded.dict_i64;
                out.dict_codes.resize(count);
                std::memcpy(out.dict_codes.data(), decoded.dict_codes.data() + offset,
                            static_cast<size_t>(count) * sizeof(uint32_t));
            }
            out.i64_data.resize(std::max<uint32_t>(count, VECTOR_SIZE));
            if (count > 0) {
                std::memcpy(out.i64_data.data(), decoded.i64_data.data() + offset,
                            static_cast<size_t>(count) * sizeof(int64_t));
            }
            break;
        }
        case ColumnType::FLOAT64: {
            out.f64_data.resize(std::max<uint32_t>(count, VECTOR_SIZE));
            if (count > 0) {
                std::memcpy(out.f64_data.data(), decoded.f64_data.data() + offset,
                            static_cast<size_t>(count) * sizeof(double));
            }
            break;
        }
        case ColumnType::BOOL: {
            out.bool_data.resize(std::max<uint32_t>(count, VECTOR_SIZE));
            if (count > 0) {
                std::memcpy(out.bool_data.data(), decoded.bool_data.data() + offset,
                            static_cast<size_t>(count) * sizeof(uint8_t));
            }
            break;
        }
        case ColumnType::STRING: {
            if (decoded.is_dict_encoded) {
                out.is_dict_encoded = true;
                out.dict_strings = decoded.dict_strings;
                out.dict_codes.resize(count);
                if (count > 0) {
                    std::memcpy(out.dict_codes.data(), decoded.dict_codes.data() + offset,
                                static_cast<size_t>(count) * sizeof(uint32_t));
                }
            } else {
                out.str_data.clear();
                if (count > 0) {
                    uint32_t base = decoded.str_data.offsets[offset];
                    uint32_t end = decoded.str_data.offsets[offset + count];
                    uint32_t bytes = end - base;
                    out.str_data.offsets.resize(count + 1);
                    for (uint16_t i = 0; i <= count; ++i) {
                        out.str_data.offsets[i] = decoded.str_data.offsets[offset + i] - base;
                    }
                    out.str_data.data.resize(bytes);
                    if (bytes > 0) {
                        std::memcpy(out.str_data.data.data(), decoded.str_data.data.data() + base,
                                    bytes);
                    }
                }
            }
            break;
        }
    }
}

}  // namespace chronovec
