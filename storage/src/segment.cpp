#include "segment.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

namespace streamforge {
namespace storage {
namespace {

constexpr uint32_t kRecordMagic = 0x53464731; // "SFG1"
constexpr size_t kHeaderSize = 24;
constexpr uint32_t kMaxKeyLength = 16 * 1024 * 1024;
constexpr uint32_t kMaxValueLength = 64 * 1024 * 1024;

void put_u32(uint8_t* out, uint32_t value) {
    out[0] = static_cast<uint8_t>(value >> 24);
    out[1] = static_cast<uint8_t>(value >> 16);
    out[2] = static_cast<uint8_t>(value >> 8);
    out[3] = static_cast<uint8_t>(value);
}

uint32_t get_u32(const uint8_t* in) {
    return (static_cast<uint32_t>(in[0]) << 24) |
           (static_cast<uint32_t>(in[1]) << 16) |
           (static_cast<uint32_t>(in[2]) << 8) |
           static_cast<uint32_t>(in[3]);
}

void put_u64(uint8_t* out, uint64_t value) {
    for (size_t i = 0; i < 8; ++i) {
        out[i] = static_cast<uint8_t>(value >> (56 - i * 8));
    }
}

uint64_t get_u64(const uint8_t* in) {
    uint64_t value = 0;
    for (size_t i = 0; i < 8; ++i) {
        value = (value << 8) | in[i];
    }
    return value;
}

uint32_t crc32(const std::string& key, const uint8_t* value, size_t value_len) {
    uint32_t crc = 0xffffffff;
    auto update = [&crc](uint8_t byte) {
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc >> 1) ^ (0xedb88320 & (0 - (crc & 1)));
        }
    };
    for (unsigned char byte : key) {
        update(byte);
    }
    for (size_t i = 0; i < value_len; ++i) {
        update(value[i]);
    }
    return ~crc;
}

bool read_header(std::fstream& file, std::array<uint8_t, kHeaderSize>& header) {
    file.read(reinterpret_cast<char*>(header.data()), header.size());
    return file.gcount() == static_cast<std::streamsize>(header.size());
}

} // namespace

Segment::Segment(uint64_t segment_id, const std::string& path)
    : segment_id_(segment_id), path_(path) {}

Segment::~Segment() {
    close();
}

int Segment::init() {
    try {
        if (!std::filesystem::exists(path_)) {
            std::ofstream create(path_, std::ios::binary);
            if (!create) {
                return -1;
            }
        }
        file_.open(path_, std::ios::binary | std::ios::in | std::ios::out);
        if (!file_) {
            return -1;
        }
        initialized_ = true;
        return build_index();
    } catch (const std::exception& e) {
        std::cerr << "Error initializing segment " << path_ << ": " << e.what() << std::endl;
        close();
        return -1;
    }
}

int Segment::write(const std::string& key, const uint8_t* data, size_t data_len) {
    if (!initialized_ || key.size() > kMaxKeyLength || data_len > kMaxValueLength ||
        (data_len > 0 && data == nullptr)) {
        return -1;
    }

    try {
        const auto key_len = static_cast<uint32_t>(key.size());
        const auto value_len = static_cast<uint32_t>(data_len);
        const auto timestamp = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count());
        const auto checksum = crc32(key, data, data_len);

        std::array<uint8_t, kHeaderSize> header{};
        put_u32(header.data(), kRecordMagic);
        put_u32(header.data() + 4, key_len);
        put_u32(header.data() + 8, value_len);
        put_u64(header.data() + 12, timestamp);
        put_u32(header.data() + 20, checksum);

        file_.clear();
        file_.seekp(static_cast<std::streamoff>(current_offset_));
        file_.write(reinterpret_cast<const char*>(header.data()), header.size());
        file_.write(key.data(), static_cast<std::streamsize>(key.size()));
        if (data_len > 0) {
            file_.write(reinterpret_cast<const char*>(data), static_cast<std::streamsize>(data_len));
        }
        file_.flush();
        if (!file_) {
            return -1;
        }

        const int fd = ::open(path_.c_str(), O_RDONLY);
        if (fd < 0) {
            return -1;
        }
        const int sync_result = ::fsync(fd);
        ::close(fd);
        if (sync_result != 0) {
            return -1;
        }

        const uint64_t record_size = kHeaderSize + key_len + value_len;
        index_[key] = IndexEntry{key, current_offset_, record_size, checksum};
        current_offset_ += record_size;
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "Error writing to segment: " << e.what() << std::endl;
        return -1;
    }
}

int Segment::read(const std::string& key, uint8_t** data, size_t* data_len) {
    if (!initialized_ || data == nullptr || data_len == nullptr) {
        return -1;
    }
    const auto it = index_.find(key);
    if (it == index_.end()) {
        return -1;
    }

    try {
        std::array<uint8_t, kHeaderSize> header{};
        file_.clear();
        file_.seekg(static_cast<std::streamoff>(it->second.offset));
        if (!read_header(file_, header) || get_u32(header.data()) != kRecordMagic) {
            return -1;
        }
        const uint32_t key_len = get_u32(header.data() + 4);
        const uint32_t value_len = get_u32(header.data() + 8);
        std::string stored_key(key_len, '\0');
        file_.read(stored_key.data(), key_len);
        std::vector<uint8_t> value(value_len);
        if (value_len > 0) {
            file_.read(reinterpret_cast<char*>(value.data()), value_len);
        }
        if (!file_ || stored_key != key ||
            crc32(stored_key, value.data(), value.size()) != get_u32(header.data() + 20)) {
            return -1;
        }

        auto* output = new uint8_t[value_len];
        if (value_len > 0) {
            std::copy(value.begin(), value.end(), output);
        }
        *data = output;
        *data_len = value_len;
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "Error reading from segment: " << e.what() << std::endl;
        return -1;
    }
}

uint64_t Segment::size() const {
    return current_offset_;
}

bool Segment::is_full(uint64_t max_size) const {
    return current_offset_ >= max_size;
}

uint64_t Segment::entry_count() const {
    return index_.size();
}

int Segment::next_offset(const std::string& prefix, uint64_t* maximum, bool* found) const {
    if (maximum == nullptr || found == nullptr) {
        return -1;
    }
    for (const auto& [key, entry] : index_) {
        if (key.size() <= prefix.size() || key.compare(0, prefix.size(), prefix) != 0) {
            continue;
        }
        uint64_t value = 0;
        const char* begin = key.data() + prefix.size();
        const char* end = key.data() + key.size();
        const auto result = std::from_chars(begin, end, value);
        if (result.ec == std::errc{} && result.ptr == end) {
            *maximum = *found ? std::max(*maximum, value) : value;
            *found = true;
        }
    }
    return 0;
}

int Segment::sync() {
    if (!initialized_) {
        return -1;
    }
    file_.flush();
    if (!file_) {
        return -1;
    }
    const int fd = ::open(path_.c_str(), O_RDONLY);
    if (fd < 0) {
        return -1;
    }
    const int result = ::fsync(fd);
    ::close(fd);
    return result;
}

int Segment::build_index() {
    if (!initialized_) {
        return -1;
    }

    try {
        const uint64_t file_size = std::filesystem::file_size(path_);
        uint64_t offset = 0;
        index_.clear();
        while (offset < file_size) {
            if (file_size - offset < kHeaderSize) {
                break;
            }
            std::array<uint8_t, kHeaderSize> header{};
            file_.clear();
            file_.seekg(static_cast<std::streamoff>(offset));
            if (!read_header(file_, header) || get_u32(header.data()) != kRecordMagic) {
                return -1;
            }
            const uint32_t key_len = get_u32(header.data() + 4);
            const uint32_t value_len = get_u32(header.data() + 8);
            if (key_len > kMaxKeyLength || value_len > kMaxValueLength) {
                return -1;
            }
            const uint64_t record_size = kHeaderSize + static_cast<uint64_t>(key_len) + value_len;
            if (record_size > file_size - offset) {
                break;
            }

            std::string key(key_len, '\0');
            file_.read(key.data(), key_len);
            std::vector<uint8_t> value(value_len);
            if (value_len > 0) {
                file_.read(reinterpret_cast<char*>(value.data()), value_len);
            }
            const uint32_t checksum = get_u32(header.data() + 20);
            if (!file_ || crc32(key, value.data(), value.size()) != checksum) {
                return -1;
            }
            index_[key] = IndexEntry{key, offset, record_size, checksum};
            offset += record_size;
        }

        if (offset != file_size) {
            file_.close();
            std::filesystem::resize_file(path_, offset);
            file_.open(path_, std::ios::binary | std::ios::in | std::ios::out);
            if (!file_) {
                initialized_ = false;
                return -1;
            }
        }
        current_offset_ = offset;
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "Error rebuilding segment index: " << e.what() << std::endl;
        return -1;
    }
}

void Segment::close() {
    if (file_.is_open()) {
        file_.flush();
        file_.close();
    }
    initialized_ = false;
}

} // namespace storage
} // namespace streamforge
