#pragma once

#include "common/endian_helper.hpp"
#include "common/gfs_config.hpp"
#include "storage/atomic_file.hpp"
#include "storage/error.hpp"
#include <absl/crc/crc32c.h>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <vector>
namespace gfs {

using chunk_handle_type = std::uint64_t;
using chunk_version_type = std::uint64_t;
using chunk_size_type = std::uint64_t;

// file schema version , if we change layout someday so need to update this
using formate_ver_type = std::uint32_t;
using magic_type = std::uint32_t;
using num_blocks_type = std::uint32_t;
using check_sum_type = absl::crc32c_t;

/**
    chunk_<H>.meta

    magic(u32)|format_ver(u32)|chunk_handle(u64)|version(u64)|
    chunk_size(u64)|num_blocks(u32)| crc[0](u32) | crc[1](u32) | ...
*/

struct ChunkMeta {
  chunk_version_type chunk_version{0};
  chunk_size_type chunk_size{0};
  num_blocks_type num_block{0};
  std::vector<check_sum_type> check_sums{};
  bool is_currupted = false;
};

struct ChunkSummary {
  chunk_handle_type chunk_handle{0};
  chunk_version_type chunk_version{0};
  chunk_size_type chunk_size{0};
  bool is_corrupted{false};
};
class ChunkStore {

private:
  static constexpr magic_type kMetaMagic = 0x4746534D;
  static constexpr formate_ver_type kMetaFormatVersion = 1;

  std::unordered_map<chunk_handle_type, ChunkMeta> chunks_table_;
  GfsConfig config_;
  std::filesystem::path chunk_server_folder{};
  std::filesystem::path chunk_server_meta_folder{};
  std::filesystem::path chunk_server_data_folder{};

private:
  auto flush_meta(chunk_handle_type chunk_handle, const ChunkMeta &meta)
      -> std::expected<void, StorageError>;

  auto verify_read_block(std::fstream &data_file, ChunkMeta &chunk_meta,
                         std::size_t block_idx, std::string &buffer)
      -> std::expected<void, StorageError>;

  auto append_internal(ChunkMeta &meta, chunk_handle_type chunk_handle,
                       std::string_view data)
      -> std::expected<void, StorageError>;

  auto pad_zeros_internal(ChunkMeta &meta, chunk_handle_type chunk_handle,
                          std::uint64_t target_size)
      -> std::expected<void, StorageError>;

public:
  ChunkStore(std::string chunk_server_id, std::filesystem::path dir,
             const GfsConfig &config);

  auto update_version(chunk_handle_type chunk_handle,
                      chunk_version_type chunk_version, bool create_if_missing)
      -> std::expected<void, StorageError>;

  auto pad_to_max(chunk_handle_type chunk_handle,
                  chunk_version_type chunk_version)
      -> std::expected<void, StorageError>;

  auto append(chunk_handle_type chunk_handle, chunk_version_type chunk_version,
              std::string_view data)
      -> std::expected<std::uint64_t, StorageError>;

  auto write_at(chunk_handle_type chunk_handle,
                chunk_version_type chunk_version, std::uint64_t offset,
                std::string_view data) -> std::expected<void, StorageError>;

  // to read [offset,offset+length)
  auto read_at(chunk_handle_type chunk_handle, chunk_version_type chunk_version,
               std::uint64_t offset, std::uint64_t length)
      -> std::expected<std::string, StorageError>;

  auto delete_chunk(chunk_handle_type chunk_handle)
      -> std::expected<void, StorageError>;

  // Atomically installs a full chunk replica pulled from a healthy peer during
  // re-replication or rebalancing. Rejects if a newer local version exists.
  auto install_cloned_chunk(chunk_handle_type chunk_handle,
                            chunk_version_type chunk_version,
                            std::string_view data)
      -> std::expected<void, StorageError>;

  auto
  copy_chunk_local(chunk_handle_type src_handle, chunk_version_type src_version,
                   chunk_handle_type dst_handle, chunk_version_type dst_version)
      -> std::expected<void, StorageError>;

  [[nodiscard]] auto list_chunks() const -> std::vector<ChunkSummary>;

  auto get_data_file_path(chunk_handle_type chunk_handle)
      -> std::filesystem::path {
    std::string chunk_data_file =
        "chunk_" + std::to_string(chunk_handle) + ".data";

    std::filesystem::path chunk_data_path =
        chunk_server_data_folder / std::filesystem::path(chunk_data_file);

    return chunk_data_path;
  }

  auto get_meta_file_path(chunk_handle_type chunk_handle)
      -> std::filesystem::path {
    std::string chunk_meta_file =
        "chunk_" + std::to_string(chunk_handle) + ".meta";

    std::filesystem::path chunk_data_path =
        chunk_server_meta_folder / std::filesystem::path(chunk_meta_file);

    return chunk_data_path;
  }
};

inline auto ChunkStore::write_at(chunk_handle_type chunk_handle,
                                 chunk_version_type chunk_version,
                                 std::uint64_t offset, std::string_view data)
    -> std::expected<void, StorageError> {
  if (!(offset <= config_.chunk_size_bytes_) ||
      !(data.size() <= config_.chunk_size_bytes_ - offset)) {
    return std::unexpected<StorageError>(StorageError::OffsetOutOfBounds);
  }

  auto it = chunks_table_.find(chunk_handle);

  if (it == chunks_table_.end()) {
    return std::unexpected<StorageError>(StorageError::ChunkNotFound);
  }

  ChunkMeta &meta = it->second;

  if (meta.is_currupted) {
    return std::unexpected<StorageError>(StorageError::MetaCorrupted);
  }
  if (meta.chunk_version != chunk_version) {
    return std::unexpected<StorageError>(StorageError::StaleVersion);
  }

  if (data.empty()) {
    return {};
  }

  if (offset > meta.chunk_size) {
    auto pad_res = pad_zeros_internal(meta, chunk_handle, offset);

    if (!pad_res)
      return std::unexpected<StorageError>(pad_res.error());

    auto append_res = append_internal(meta, chunk_handle, data);

    if (!append_res)
      return std::unexpected<StorageError>(append_res.error());

    return {};
  }

  if (offset == meta.chunk_size) {
    auto append_res = append_internal(meta, chunk_handle, data);

    if (!append_res)
      return std::unexpected<StorageError>(append_res.error());

    return {};
  }

  std::optional<std::string_view> overflow_tail;
  if (offset < meta.chunk_size && offset + data.size() > meta.chunk_size) {
    std::uint64_t overflow = (offset + data.size()) - meta.chunk_size;
    overflow_tail = data.substr(data.size() - overflow, overflow);
    data = data.substr(0, data.size() - overflow);
  }

  if (offset + data.size() <= meta.chunk_size) {
    std::uint64_t B = config_.checksum_block_size_bytes_;
    std::uint64_t first_block = offset / B;
    std::uint64_t last_block = (offset + data.size() - 1) / B;

    if (first_block == last_block) {
      std::fstream file_reader{get_data_file_path(chunk_handle),
                               std::ios::in | std::ios::binary};
      if (!file_reader.is_open()) {
        return std::unexpected<StorageError>(StorageError::IoError);
      }

      std::string buffer;
      buffer.reserve(B);
      auto res = verify_read_block(file_reader, meta, first_block, buffer);
      if (!res) {
        return std::unexpected<StorageError>(res.error());
      }
      file_reader.close();

      std::string old_buffer = buffer;
      absl::crc32c_t old_crc = meta.check_sums[first_block];

      std::uint64_t start_idx = offset - (B * first_block);
      buffer.replace(start_idx, data.size(), data);

      meta.check_sums[first_block] = absl::ComputeCrc32c(buffer);

      std::fstream file_writer{get_data_file_path(chunk_handle),
                               std::ios::in | std::ios::out | std::ios::binary};

      if (!file_writer.is_open()) {
        meta.check_sums[first_block] = old_crc;
        return std::unexpected<StorageError>(StorageError::IoError);
      }

      auto rollback_single = [&]() {
        file_writer.clear();
        file_writer.seekp(static_cast<std::streamoff>(first_block * B));
        file_writer.write(old_buffer.data(), old_buffer.size());
        file_writer.flush();

        meta.check_sums[first_block] = old_crc;
        if (!file_writer.good()) {
          meta.is_currupted = true;
        }
      };

      file_writer.seekp(static_cast<std::streamoff>(first_block * B));
      file_writer.write(buffer.data(), buffer.size());
      file_writer.flush();

      if (!file_writer.good()) {
        rollback_single();
        return std::unexpected<StorageError>(StorageError::IoError);
      }

      if (auto flush_res = flush_meta(chunk_handle, meta); !flush_res) {
        rollback_single();
        return flush_res;
      }

      file_writer.close();
    } else {
      std::fstream file_reader{get_data_file_path(chunk_handle),
                               std::ios::in | std::ios::binary};
      if (!file_reader.is_open()) {
        return std::unexpected<StorageError>(StorageError::IoError);
      }

      std::string buffer;
      buffer.reserve(B);

      std::uint64_t data_idx = 0;

      std::string old_first_buffer;
      std::string old_last_buffer;

      ChunkMeta old_meta = meta;
      for (std::uint64_t i = first_block; i <= last_block; i++) {

        if (i == first_block) {
          auto res = verify_read_block(file_reader, meta, i, buffer);
          if (!res) {
            return std::unexpected<StorageError>(res.error());
          }
          old_first_buffer = buffer;

          std::uint64_t start_idx = offset - (B * first_block);
          std::uint64_t length = (B * (first_block + 1)) - offset;

          buffer.replace(start_idx, length, data.substr(data_idx, length));
          meta.check_sums[first_block] = absl::ComputeCrc32c(buffer);

          data_idx += length;
          continue;
        }

        if (i == last_block) {
          auto res = verify_read_block(file_reader, meta, i, buffer);
          if (!res) {
            return std::unexpected<StorageError>(res.error());
          }
          old_last_buffer = buffer;

          std::uint64_t length = (offset + data.size()) - (last_block * B);
          buffer.replace(0, length, data.substr(data_idx, length));
          meta.check_sums[last_block] = absl::ComputeCrc32c(buffer);

          data_idx += length;
          continue;
        }

        meta.check_sums[i] = absl::ComputeCrc32c(data.substr(data_idx, B));
        data_idx += B;
      }

      file_reader.close();

      std::fstream file_writer{get_data_file_path(chunk_handle),
                               std::ios::in | std::ios::out | std::ios::binary};
      if (!file_writer.is_open()) {
        meta = old_meta;
        return std::unexpected<StorageError>(StorageError::IoError);
      }

      auto rollback_multi = [&]() {
        file_writer.clear();
        file_writer.seekp(static_cast<std::streamoff>(first_block * B));
        file_writer.write(old_first_buffer.data(), old_first_buffer.size());

        file_writer.seekp(static_cast<std::streamoff>(last_block * B));
        file_writer.write(old_last_buffer.data(), old_last_buffer.size());
        file_writer.flush();

        meta = old_meta;
        if (!file_writer.good()) {
          meta.is_currupted = true;
        }
      };

      file_writer.seekp(static_cast<std::streamoff>(offset));
      file_writer.write(data.data(), data.size());
      file_writer.flush();

      if (!file_writer.good()) {
        rollback_multi();
        return std::unexpected<StorageError>(StorageError::IoError);
      }

      if (auto flush_res = flush_meta(chunk_handle, meta); !flush_res) {
        rollback_multi();
        return flush_res;
      }

      file_writer.close();
    }
  }

  if (overflow_tail) {
    auto append_res = append_internal(meta, chunk_handle, *overflow_tail);
    if (!append_res) {
      return std::unexpected<StorageError>(append_res.error());
    }
  }

  return {};
}

inline auto ChunkStore::append(chunk_handle_type chunk_handle,
                               chunk_version_type chunk_version,
                               std::string_view data)
    -> std::expected<std::uint64_t, StorageError> {

  auto it = chunks_table_.find(chunk_handle);

  if (it == chunks_table_.end()) {
    return std::unexpected<StorageError>(StorageError::ChunkNotFound);
  }

  ChunkMeta &meta = it->second;
  if (meta.is_currupted) {
    return std::unexpected<StorageError>(StorageError::MetaCorrupted);
  }

  if (meta.chunk_version != chunk_version) {
    return std::unexpected<StorageError>(StorageError::StaleVersion);
  }
  if (meta.chunk_size + data.size() > config_.chunk_size_bytes_) {
    return std::unexpected<StorageError>(StorageError::ChunkFull);
  }

  std::uint64_t assigned_offset = meta.chunk_size;
  auto res = append_internal(meta, chunk_handle, data);

  if (!res)
    return std::unexpected<StorageError>(res.error());

  return assigned_offset;
}

inline auto ChunkStore::update_version(chunk_handle_type chunk_handle,
                                       chunk_version_type chunk_version,
                                       bool create_if_missing)
    -> std::expected<void, StorageError> {

  auto it = chunks_table_.find(chunk_handle);

  if (create_if_missing && it == chunks_table_.end()) {

    ChunkMeta meta;
    meta.chunk_size = 0;
    meta.chunk_version = chunk_version;
    meta.check_sums = std::vector<check_sum_type>{};
    meta.is_currupted = false;
    meta.num_block = 0;

    auto res = flush_meta(chunk_handle, meta);

    if (!res) {
      if (std::filesystem::exists(get_meta_file_path(chunk_handle))) {
        std::filesystem::remove(get_meta_file_path(chunk_handle));
      }
      return std::unexpected<StorageError>(StorageError::IoError);
    }

    std::ofstream data_file(get_data_file_path(chunk_handle),
                            std::ios::out |
                                std::ios::noreplace); // create the data file
    if (!data_file.is_open()) {
      std::error_code rm_ec;
      std::filesystem::remove(get_meta_file_path(chunk_handle), rm_ec);
      return std::unexpected<StorageError>(StorageError::IoError);
    }
    chunks_table_.insert({chunk_handle, meta});
    return {};
  }

  if (it == chunks_table_.end())
    return std::unexpected(StorageError::ChunkNotFound);

  if (it->second.is_currupted) {
    return std::unexpected<StorageError>(StorageError::MetaCorrupted);
  }

  chunk_version_type old_chunk_version = it->second.chunk_version;

  if (chunk_version < old_chunk_version) {
    return std::unexpected<StorageError>(StorageError::StaleVersion);
  }
  it->second.chunk_version = chunk_version;

  if (auto res = flush_meta(chunk_handle, it->second); !res) {
    it->second.chunk_version = old_chunk_version;
    return res;
  }

  return {};
}

inline auto ChunkStore::pad_to_max(chunk_handle_type chunk_handle,
                                   chunk_version_type chunk_version)
    -> std::expected<void, StorageError> {
  auto it = chunks_table_.find(chunk_handle);

  if (it == chunks_table_.end()) {
    return std::unexpected<StorageError>(StorageError::ChunkNotFound);
  }

  if (it->second.is_currupted)
    return std::unexpected{StorageError::MetaCorrupted};

  if (it->second.chunk_version != chunk_version) {
    return std::unexpected<StorageError>(StorageError::StaleVersion);
  }

  if (it->second.chunk_size >= config_.chunk_size_bytes_) {
    return {};
  }

  return pad_zeros_internal(it->second, chunk_handle,
                            config_.chunk_size_bytes_);
}

inline auto ChunkStore::delete_chunk(chunk_handle_type chunk_handle)
    -> std::expected<void, StorageError> {
  auto it = chunks_table_.find(chunk_handle);
  if (it == chunks_table_.end()) {
    return std::unexpected<StorageError>(StorageError::ChunkNotFound);
  }

  std::error_code data_ec;
  std::filesystem::remove(get_data_file_path(chunk_handle), data_ec);

  std::error_code meta_ec;
  std::filesystem::remove(get_meta_file_path(chunk_handle), meta_ec);

  if (data_ec || meta_ec) {
    return std::unexpected<StorageError>(StorageError::IoError);
  }

  chunks_table_.erase(it);
  return {};
}

inline auto ChunkStore::install_cloned_chunk(chunk_handle_type chunk_handle,
                                             chunk_version_type chunk_version,
                                             std::string_view data)
    -> std::expected<void, StorageError> {
  if (data.size() > config_.chunk_size_bytes_) {
    return std::unexpected(StorageError::OffsetOutOfBounds);
  }

  auto it = chunks_table_.find(chunk_handle);
  const bool existed = (it != chunks_table_.end());
  if (existed && !it->second.is_currupted &&
      it->second.chunk_version > chunk_version) {
    return std::unexpected(StorageError::StaleVersion);
  }

  const std::size_t B = config_.checksum_block_size_bytes_;
  ChunkMeta meta;
  meta.chunk_version = chunk_version;
  meta.chunk_size = data.size();
  meta.is_currupted = false;
  meta.check_sums.reserve((data.size() + B - 1) / B);

  for (std::size_t pos = 0; pos < data.size(); pos += B) {
    const std::size_t len = std::min(B, data.size() - pos);
    meta.check_sums.push_back(absl::ComputeCrc32c(data.substr(pos, len)));
  }
  meta.num_block = static_cast<num_blocks_type>(meta.check_sums.size());

  // Atomically stage and swap chunk_<H>.data.
  AtomicFile data_file{get_data_file_path(chunk_handle)};
  if (!data.empty()) {
    data_file.stream().write(data.data(),
                             static_cast<std::streamsize>(data.size()));
    if (!data_file.stream().good()) {
      return std::unexpected(StorageError::IoError);
    }
  }
  if (auto commit_res = data_file.commit(); !commit_res) {
    return commit_res;
  }

  // Atomically stage and swap chunk_<H>.meta.
  if (auto meta_res = flush_meta(chunk_handle, meta); !meta_res) {
    if (!existed) {
      std::error_code rm_ec;
      std::filesystem::remove(get_data_file_path(chunk_handle), rm_ec);
    } else {
      it->second.is_currupted = true;
    }
    return meta_res;
  }

  chunks_table_[chunk_handle] = std::move(meta);
  return {};
}

inline auto ChunkStore::copy_chunk_local(chunk_handle_type src_handle,
                                         chunk_version_type src_version,
                                         chunk_handle_type dst_handle,
                                         chunk_version_type dst_version)
    -> std::expected<void, StorageError> {
  if (src_handle == dst_handle) {
    return std::unexpected(StorageError::InvalidArgument);
  }

  auto src_it = chunks_table_.find(src_handle);
  if (src_it == chunks_table_.end()) {
    return std::unexpected(StorageError::ChunkNotFound);
  }

  const ChunkMeta &src_meta = src_it->second;
  if (src_meta.is_currupted) {
    return std::unexpected(StorageError::MetaCorrupted);
  }
  if (src_meta.chunk_version != src_version) {
    return std::unexpected(StorageError::StaleVersion);
  }

  auto dst_it = chunks_table_.find(dst_handle);
  const bool dst_existed = (dst_it != chunks_table_.end());
  if (dst_existed && !dst_it->second.is_currupted &&
      dst_it->second.chunk_version > dst_version) {
    return std::unexpected(StorageError::StaleVersion);
  }

  // Copy chunk_<src>.data to a staged chunk_<dst>.data and atomically swap.
  AtomicFile dst_data_file{get_data_file_path(dst_handle)};
  if (src_meta.chunk_size > 0) {
    std::ifstream src_file{get_data_file_path(src_handle), std::ios::binary};
    if (!src_file.is_open()) {
      return std::unexpected(StorageError::IoError);
    }

    std::vector<char> buffer(config_.checksum_block_size_bytes_);
    std::uint64_t remaining = src_meta.chunk_size;
    while (remaining > 0) {
      const std::size_t to_read =
          std::min<std::uint64_t>(remaining, buffer.size());
      src_file.read(buffer.data(), static_cast<std::streamsize>(to_read));
      if (src_file.bad() ||
          static_cast<std::size_t>(src_file.gcount()) != to_read) {
        return std::unexpected(StorageError::IoError);
      }

      dst_data_file.stream().write(buffer.data(),
                                   static_cast<std::streamsize>(to_read));
      if (!dst_data_file.stream().good()) {
        return std::unexpected(StorageError::IoError);
      }
      remaining -= to_read;
    }
  }

  if (auto commit_res = dst_data_file.commit(); !commit_res) {
    return commit_res;
  }

  // Reuse source checksums directly since the copied bytes are identical.
  ChunkMeta dst_meta;
  dst_meta.chunk_version = dst_version;
  dst_meta.chunk_size = src_meta.chunk_size;
  dst_meta.num_block = src_meta.num_block;
  dst_meta.check_sums = src_meta.check_sums;
  dst_meta.is_currupted = false;

  if (auto meta_res = flush_meta(dst_handle, dst_meta); !meta_res) {
    if (!dst_existed) {
      std::error_code rm_ec;
      std::filesystem::remove(get_data_file_path(dst_handle), rm_ec);
    } else {
      dst_it->second.is_currupted = true;
    }
    return meta_res;
  }

  chunks_table_[dst_handle] = std::move(dst_meta);
  return {};
}

inline auto ChunkStore::list_chunks() const -> std::vector<ChunkSummary> {
  std::vector<ChunkSummary> reports;
  reports.reserve(chunks_table_.size());
  for (const auto &[handle, meta] : chunks_table_) {
    reports.push_back(ChunkSummary{
        .chunk_handle = handle,
        .chunk_version = meta.chunk_version,
        .chunk_size = meta.chunk_size,
        .is_corrupted = meta.is_currupted,
    });
  }
  return reports;
}

inline auto ChunkStore::pad_zeros_internal(ChunkMeta &meta,
                                           chunk_handle_type chunk_handle,
                                           std::uint64_t target_size)
    -> std::expected<void, StorageError> {
  if (target_size <= meta.chunk_size)
    return {};

  static constexpr std::size_t kZeroBufferBytes = 64 * 1024;
  static const std::string kZeroBuffer(kZeroBufferBytes, '\0');

  std::uint64_t remaining = target_size - meta.chunk_size;
  while (remaining > 0) {
    const std::size_t slice_len =
        static_cast<std::size_t>(std::min<std::uint64_t>(remaining, kZeroBufferBytes));
    if (auto res = append_internal(
            meta, chunk_handle, std::string_view{kZeroBuffer.data(), slice_len});
        !res) {
      return res;
    }
    remaining -= slice_len;
  }
  return {};
}

inline auto ChunkStore::append_internal(ChunkMeta &meta,
                                        chunk_handle_type chunk_handle,
                                        std::string_view data)
    -> std::expected<void, StorageError> {

  const std::size_t &B = config_.checksum_block_size_bytes_;

  // use to revert meta
  std::uint64_t old_pos = meta.chunk_size;
  std::optional<absl::crc32c_t> old_tail_crc{std::nullopt};

  if (!meta.check_sums.empty()) {
    old_tail_crc = meta.check_sums.back();
  }
  chunk_size_type old_chunk_size = meta.chunk_size;
  num_blocks_type old_num_block = meta.num_block;

  std::ofstream data_file{get_data_file_path(chunk_handle),
                          std::ios::binary | std::ios::app};
  if (!data_file.is_open())
    return std::unexpected{StorageError::IoError};

  auto rollback = [&]() {
    if (data_file.is_open()) {
      data_file.close();
    }
    meta.check_sums.erase(meta.check_sums.begin() + old_num_block,
                          meta.check_sums.end());
    if (old_tail_crc) {
      meta.check_sums.back() = old_tail_crc.value();
    }
    meta.chunk_size = old_chunk_size;
    meta.num_block = old_num_block;

    std::error_code ec;
    std::filesystem::resize_file(get_data_file_path(chunk_handle), old_pos, ec);
  };

  // for string data
  std::uint64_t data_idx = 0;

  std::uint64_t data_size = data.size();

  // tail of current block partial fill
  if (meta.chunk_size % B != 0) {
    std::uint64_t tail_space = B - (meta.chunk_size % B);

    std::uint64_t length_to_write = std::min(data.size(), tail_space);
    data_file.write(data.data() + data_idx, length_to_write);

    if (!data_file.good()) {
      rollback();
      return std::unexpected<StorageError>(StorageError::IoError);
    }

    if (old_tail_crc) {
      meta.check_sums.back() = absl::ExtendCrc32c(
          meta.check_sums.back(), data.substr(data_idx, length_to_write));
    } else {
      meta.check_sums.push_back(
          absl::ComputeCrc32c(data.substr(data_idx, length_to_write)));
    }
    data_idx += length_to_write;
  }

  while (data_idx < data.size()) {
    std::uint64_t remaining_length = data.size() - data_idx;
    std::uint64_t length_to_write = std::min(remaining_length, B);

    data_file.write(data.data() + data_idx, length_to_write);

    if (!data_file.good()) {
      rollback();
      return std::unexpected<StorageError>(StorageError::IoError);
    }

    meta.check_sums.push_back(
        absl::ComputeCrc32c(data.substr(data_idx, length_to_write)));
    data_idx += length_to_write;
  }

  // update meta

  meta.chunk_size += data.size();
  meta.num_block = static_cast<num_blocks_type>(meta.check_sums.size());

  data_file.close();
  if (!data_file.good()) {
    rollback();
    return std::unexpected{StorageError::IoError};
  }

  if (auto res = flush_meta(chunk_handle, meta); !res) {
    rollback();
    return res;
  }

  return {};
}

inline auto ChunkStore::flush_meta(chunk_handle_type chunk_handle,
                                   const ChunkMeta &meta)
    -> std::expected<void, StorageError> {

  constexpr std::uint64_t total_length =
      sizeof(magic_type) + sizeof(formate_ver_type) +
      sizeof(chunk_handle_type) + sizeof(chunk_version_type) +
      sizeof(chunk_size_type) + sizeof(num_blocks_type);

  /*
      magic(u32)|format_ver(u32)|chunk_handle(u64)|version(u64)|
    chunk_size(u64)|num_blocks(u32)| crc[0](u32) | crc[1](u32) | ...
  */
  std::string meta_buffer;
  meta_buffer.reserve(total_length +
                      meta.check_sums.size() * (sizeof(check_sum_type)));

  auto append_raw = [&meta_buffer](auto val) {
    meta_buffer.append(reinterpret_cast<const char *>(&val), sizeof(val));
  };

  // Fixed-width little-endian binary layout:
  // magic(u32) | format_ver(u32) | chunk_handle(u64) | version(u64) |
  // chunk_size(u64) | num_blocks(u32) | crc[0..N-1](u32)
  append_raw(to_little_endian_32(kMetaMagic));
  append_raw(to_little_endian_32(kMetaFormatVersion));
  append_raw(to_little_endian_64(chunk_handle));
  append_raw(to_little_endian_64(meta.chunk_version));
  append_raw(to_little_endian_64(meta.chunk_size));
  append_raw(to_little_endian_32(meta.num_block));

  for (const auto &crc : meta.check_sums) {
    append_raw(to_little_endian_32(static_cast<std::uint32_t>(crc)));
  }

  AtomicFile file{get_meta_file_path(chunk_handle)};
  auto &file_writer = file.stream();

  file_writer.write(meta_buffer.data(), meta_buffer.size());

  if (!file_writer.good()) {
    return std::unexpected<StorageError>(StorageError::IoError);
  }

  std::expected<void, StorageError> res = file.commit();

  if (!res)
    return res;

  return {};
}

inline auto
ChunkStore::verify_read_block(std::fstream &data_file, ChunkMeta &chunk_meta,
                              std::size_t block_idx, std::string &buffer)
    -> std::expected<void, StorageError> {

  // chunk_meta.chunk_size - block_idx * config_.checksum_block_size_bytes_
  // refers to last block data since it may not be full
  const auto &B = config_.checksum_block_size_bytes_;
  std::uint64_t length_to_read =
      std::min<std::uint64_t>(B, chunk_meta.chunk_size - block_idx * B);

  data_file.seekg(block_idx * B, std::ios::beg);

  buffer.resize(length_to_read);

  data_file.read(buffer.data(), length_to_read);

  if (data_file.bad() || data_file.gcount() != length_to_read) {
    return std::unexpected<StorageError>(StorageError::IoError);
  }

  absl::crc32c_t crc = absl::ComputeCrc32c(buffer);

  if (chunk_meta.check_sums[block_idx] != crc) {
    chunk_meta.is_currupted = true;
    return std::unexpected<StorageError>(StorageError::ChecksumMismatch);
  }

  return {};
}

inline auto ChunkStore::read_at(chunk_handle_type chunk_handle,
                                chunk_version_type chunk_version,
                                std::uint64_t offset, std::uint64_t length)
    -> std::expected<std::string, StorageError> {
  auto it = chunks_table_.find(chunk_handle);

  if (it == chunks_table_.end()) {
    return std::unexpected<StorageError>(StorageError::ChunkNotFound);
  }

  const ChunkMeta &chunk_meta = it->second;

  if (chunk_meta.is_currupted) {
    return std::unexpected<StorageError>(StorageError::MetaCorrupted);
  }
  if (chunk_meta.chunk_version != chunk_version) {
    return std::unexpected<StorageError>(StorageError::StaleVersion);
  }
  if (chunk_meta.chunk_size <= offset) {
    return std::unexpected<StorageError>(StorageError::OffsetOutOfBounds);
  }

  if (length == 0) {
    return std::string{};
  }

  if (length > chunk_meta.chunk_size - offset) {
    length = chunk_meta.chunk_size - offset;
  }
  /*
    every [offset, offset + length) read op , we splits into B
    indices, here B = 64kb:
    first_block = (offset/B)
    last_block = (offset + length - 1)/B
  */
  std::size_t B = config_.checksum_block_size_bytes_; // 64kb
  std::size_t first_block = offset / B;
  std::size_t last_block = (offset + length - 1) / B;

  std::string result;
  result.reserve(length);

  std::string buffer;
  buffer.resize(B);

  std::ifstream file{get_data_file_path(chunk_handle), std::ios::binary};

  if (!file.is_open()) {
    return std::unexpected<StorageError>(StorageError::IoError);
  }

  // we read the entire data of each block to verify checksum
  // even if client ask some subset of that data
  for (std::size_t i = first_block; i <= last_block; i++) {
    std::size_t starting_offset = i * B;

    //  chunk_meta.chunk_size - starting_offset ->  if current block is
    //  the last block and has not been completely fill, this is used
    // to verify checksum not to send data to client
    std::size_t legnth_to_read =
        std::min(B, chunk_meta.chunk_size - starting_offset);

    file.seekg(static_cast<std::streamoff>(starting_offset));
    file.read(reinterpret_cast<char *>(buffer.data()), legnth_to_read);

    if (file.bad() || file.gcount() == 0 ||
        static_cast<std::size_t>(file.gcount()) != legnth_to_read) {
      std::cout << ("issue when reading data of chunk handle: " +
                    std::to_string(chunk_handle))
                << std::endl;
      return std::unexpected<StorageError>(StorageError::IoError);
    }

    absl::crc32c_t crc =
        absl::ComputeCrc32c(absl::string_view(buffer.data(), legnth_to_read));

    if (crc != chunk_meta.check_sums[i]) {
      it->second.is_currupted = true;
      return std::unexpected<StorageError>(StorageError::ChecksumMismatch);
    }
    std::size_t slice_start = (i == first_block) ? (offset % B) : 0;

    std::size_t slice_end = legnth_to_read;
    if (i == last_block) {
      const std::size_t rem = (offset + length) % B;
      slice_end = (rem == 0) ? B : rem;
    }

    result.append(buffer.data() + slice_start, slice_end - slice_start);
  }

  return result;
}

inline ChunkStore::ChunkStore(std::string chunk_server_id,
                              std::filesystem::path dir,
                              const GfsConfig &config)
    : config_(config) {
  chunk_server_folder = dir / std::filesystem::path(chunk_server_id);

  chunk_server_meta_folder = chunk_server_folder / "meta";
  chunk_server_data_folder = chunk_server_folder / "data";

  std::error_code ec;
  std::filesystem::create_directories(chunk_server_folder, ec);
  if (ec) {
    throw std::runtime_error("issue when creating chunk folder");
  }

  std::filesystem::create_directories(chunk_server_meta_folder, ec);
  if (ec) {
    throw std::runtime_error("issue when creating chunk folder");
  }

  std::filesystem::create_directories(chunk_server_data_folder, ec);
  if (ec) {
    throw std::runtime_error("issue when creating chunk folder");
  }

  for (const auto &entry :
       std::filesystem::directory_iterator(chunk_server_meta_folder)) {

    if (!entry.is_regular_file() || entry.path().extension() != ".meta") {
      continue;
    }
    std::ifstream file(entry.path(), std::ios::binary);

    if (!file.is_open()) {
      std::cout << ("issue when opening chunk folder") << std::endl;
      continue;
    }

    /*
      magic(u32)|format_ver(u32)|chunk_handle(u64)|version(u64)|
  chunk_size(u64)|num_blocks(u32)|
    */

    magic_type magic_num;
    formate_ver_type formate_ver;
    chunk_handle_type chunk_handle;
    chunk_version_type chunk_version;
    chunk_size_type chunk_size;
    num_blocks_type num_blocks;

    constexpr std::uint64_t total_length =
        sizeof(magic_type) + sizeof(formate_ver_type) +
        sizeof(chunk_handle_type) + sizeof(chunk_version_type) +
        sizeof(chunk_size_type) + sizeof(num_blocks_type);

    std::array<std::byte, total_length> meta_buffer;

    file.read(reinterpret_cast<char *>(meta_buffer.data()), total_length);

    if (file.bad() || file.gcount() == 0 ||
        file.gcount() < (sizeof(magic_type) + sizeof(formate_ver_type) +
                         sizeof(chunk_handle_type))) {
      std::cout << ("issue when reading meta data of chunk " +
                    entry.path().filename().string())
                << std::endl;
      continue;
    }

    std::byte *buffer_ptr = meta_buffer.data();
    std::memcpy(&magic_num, buffer_ptr, sizeof(magic_type));
    magic_num = from_little_endian_32(magic_num);

    if (magic_num != kMetaMagic) {
      std::cout << ("meta data of chunk " + entry.path().filename().string() +
                    " does not match magic number")
                << std::endl;
      continue;
    }

    buffer_ptr += sizeof(magic_num);

    std::memcpy(&formate_ver, buffer_ptr, sizeof(formate_ver_type));
    buffer_ptr += sizeof(formate_ver_type);
    formate_ver = from_little_endian_32(formate_ver);

    std::memcpy(&chunk_handle, buffer_ptr, sizeof(chunk_handle_type));
    buffer_ptr += sizeof(chunk_handle_type);
    chunk_handle = from_little_endian_64(chunk_handle);

    std::string chunk_data_file =
        "chunk_" + std::to_string(chunk_handle) + ".data";

    std::filesystem::path chunk_data_path =
        chunk_server_data_folder / std::filesystem::path(chunk_data_file);

    if (file.gcount() != total_length || formate_ver != kMetaFormatVersion ||
        !(std::filesystem::exists(chunk_data_path) &&
          std::filesystem::is_regular_file(chunk_data_path))) {
      chunks_table_.insert({chunk_handle, ChunkMeta{.is_currupted = true}});
      continue;
    }

    std::memcpy(&chunk_version, buffer_ptr, sizeof(chunk_version_type));
    buffer_ptr += sizeof(chunk_version_type);
    chunk_version = from_little_endian_64(chunk_version);

    std::memcpy(&chunk_size, buffer_ptr, sizeof(chunk_size_type));
    buffer_ptr += sizeof(chunk_size_type);
    chunk_size = from_little_endian_64(chunk_size);

    std::memcpy(&num_blocks, buffer_ptr, sizeof(num_blocks_type));
    buffer_ptr += sizeof(num_blocks_type);
    num_blocks = from_little_endian_32(num_blocks);

    std::error_code size_ec;
    if (chunk_size > config_.chunk_size_bytes_ ||
        std::filesystem::file_size(chunk_data_path, size_ec) != chunk_size ||
        size_ec) {
      chunks_table_.insert({chunk_handle, ChunkMeta{.is_currupted = true}});
      continue;
    }

    // get the number of blocks used
    num_blocks_type expected_blocks =
        (chunk_size + config_.checksum_block_size_bytes_ - 1) /
        config_.checksum_block_size_bytes_;

    if (num_blocks != expected_blocks) {
      chunks_table_.insert({chunk_handle, ChunkMeta{.is_currupted = true}});
      continue;
    }

    std::vector<check_sum_type> check_sums;
    bool is_currupted = false;
    for (num_blocks_type i = 0; i < num_blocks; i++) {

      std::uint32_t raw_crc{};
      file.read(reinterpret_cast<char *>(&raw_crc), sizeof(raw_crc));

      // EOF is decided by num_blocks, so while in loop file.gcount() != 0
      if (file.bad() || file.gcount() == 0 ||
          file.gcount() != sizeof(check_sum_type)) {
        std::cout << ("issue when reading checksum of chunk " +
                      entry.path().filename().string())
                  << std::endl;
        is_currupted = true;
        chunks_table_.insert({chunk_handle, ChunkMeta{.is_currupted = true}});
        break;
      }

      raw_crc = from_little_endian_32(raw_crc);
      check_sums.push_back(absl::crc32c_t{raw_crc});
    }

    if (!is_currupted) {
      chunks_table_.insert(
          {chunk_handle, ChunkMeta{chunk_version, chunk_size, num_blocks,
                                   std::move(check_sums)}});
    }
  }
}
} // namespace gfs