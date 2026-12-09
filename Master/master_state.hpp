#pragma once

#include "common/gfs_config.hpp"
#include "paths/path_locks.hpp"
#include "storage/namespace_trie.hpp"
#include <chrono>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>

namespace gfs {

struct ChunkMetadata {
  std::uint64_t chunk_handle_{0};
  std::uint64_t chunk_version_{1}; // persistent
  std::uint64_t ref_count_{1};     // persistent

  // Ephemeral state (rebuilt from Heartbeats, not persisted)
  std::unordered_set<std::string> replicas_;
  std::string lease_holder_;
  std::chrono::steady_clock::time_point lease_expiry_{};
};

struct ChunkserverInfo {
  std::string server_id_;
  std::string endpoint_;
  std::string rack_id_;
  std::uint64_t disk_free_bytes_{0};
  std::chrono::steady_clock::time_point last_heartbeat_{};
  bool is_alive_{true};
  std::deque<std::chrono::steady_clock::time_point> recent_creations_;
  std::unordered_set<std::uint64_t> hosted_chunks_;
};

class MasterState {
private:
  GfsConfig config_;
  std::shared_ptr<PathLockManager> path_lock_manager_;
  NamespaceTrie namespace_trie_;

  mutable std::mutex metadata_mutex_;
  std::unordered_map<std::uint64_t, ChunkMetadata> chunk_map_;
  std::unordered_map<std::string, ChunkserverInfo> server_map_;
  std::uint64_t next_chunk_handle_{1};

public:
  explicit MasterState(GfsConfig config = GfsConfig{})
      : config_(std::move(config)),
        path_lock_manager_(PathLockManager::create()) {}
};

} // namespace gfs