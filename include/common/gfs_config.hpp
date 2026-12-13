#pragma once
#include <cassert>
#include <chrono>
#include <cstddef>
namespace gfs {

static constexpr std::size_t kb_1 = 1024;
static constexpr std::size_t mb_1 = 1024 * kb_1;
class GfsConfig {
public:
  std::size_t chunk_size_bytes_;
  std::size_t checksum_block_size_bytes_;
  std::size_t max_record_append_bytes_;
  std::chrono::milliseconds lease_timeout_;
  std::chrono::milliseconds heartbeat_interval_;
  std::chrono::milliseconds dead_server_timeout_;
  std::size_t replication_factor_;
  std::size_t mutation_cache_max_bytes_;
  std::chrono::milliseconds mutation_cache_ttl_;
  std::chrono::milliseconds hidden_file_retention_;

  GfsConfig(
      std::size_t chunk_size_bytes = (64 * mb_1),
      std::size_t checksum_block_size_bytes = (64 * kb_1),
      std::chrono::milliseconds lease_timeout = std::chrono::seconds{60},
      std::chrono::milliseconds heartbeat_interval = std::chrono::seconds(2),
      std::chrono::milliseconds dead_server_timeout = std::chrono::seconds(10),
      std::size_t replication_factor = 3,
      std::size_t mutation_cache_max_bytes = (256 * mb_1),
      std::chrono::milliseconds mutation_cache_ttl = std::chrono::seconds(60),
      std::chrono::milliseconds hidden_file_retention = std::chrono::hours{72})
      : chunk_size_bytes_{chunk_size_bytes},
        checksum_block_size_bytes_{checksum_block_size_bytes},
        lease_timeout_(lease_timeout), heartbeat_interval_(heartbeat_interval),
        dead_server_timeout_(dead_server_timeout),
        replication_factor_(replication_factor),
        mutation_cache_max_bytes_(mutation_cache_max_bytes),
        mutation_cache_ttl_(mutation_cache_ttl),
        hidden_file_retention_{hidden_file_retention} {

    assert(chunk_size_bytes_ % checksum_block_size_bytes_ == 0 &&
           "checksum_block_size_bytes ( must evenly divide chunk_size_bytes)");

    max_record_append_bytes_ = (chunk_size_bytes / 4);
  }
};
} // namespace gfs
