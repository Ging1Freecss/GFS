#pragma once

#include "common/endian_helper.hpp"
#include "common/gfs_config.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <tuple>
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
using check_sum_type = std::uint32_t;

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
class ChunkStore {

private:
  static constexpr magic_type kMetaMagic = 0x4746534D;
  static constexpr formate_ver_type kMetaFormatVersion = 1;

  std::unordered_map<chunk_handle_type, ChunkMeta> chunks_table_;
  GfsConfig config_;
  std::filesystem::path chunk_server_folder{};
  std::filesystem::path chunk_server_meta_folder{};
  std::filesystem::path chunk_server_data_folder{};

public:
  ChunkStore(std::string chunk_server_id, std::filesystem::path dir,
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

        check_sum_type check_sum{};
        file.read(reinterpret_cast<char *>(&check_sum), sizeof(check_sum_type));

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

        check_sum = from_little_endian_32(check_sum);
        check_sums.push_back(check_sum);
      }

      if (!is_currupted) {
        chunks_table_.insert(
            {chunk_handle, ChunkMeta{chunk_version, chunk_size, num_blocks,
                                     std::move(check_sums)}});
      }
    }
  }
};
} // namespace gfs