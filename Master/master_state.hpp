#pragma once

#include "common/gfs_config.hpp"
#include "gfs_master.pb.h"
#include "gfs_master_oplog.pb.h"
#include "paths/path_locks.hpp"
#include "storage/chunk_store.hpp"
#include "storage/error.hpp"
#include "storage/master_oplog.hpp"
#include "storage/namespace_trie.hpp"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <expected>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace gfs {

[[nodiscard]] constexpr auto ToMasterStatus(StorageError err) noexcept
    -> gfs_master::MasterStatus {
  switch (err) {
  case StorageError::InvalidArgument:
    return gfs_master::MasterStatus::MASTER_INVALID_PATH;
  default:
    return gfs_master::MasterStatus::MASTER_INTERNAL_ERROR;
  }
}

struct ChunkMetadata {
  std::uint64_t chunk_handle_{0};
  std::uint64_t chunk_version_{1}; // persistent
  std::uint64_t ref_count_{1};     // persistent

  // Derived from NamespaceTrie (not persisted in oplog/checkpoint):
  // max replication_factor_ across referencing files, and true iff no live
  // (non-/.hidden) file still references this chunk.
  std::uint64_t target_replication_factor_{3};
  bool is_deleted_{false};

  // Ephemeral state (rebuilt from Heartbeats, not persisted)
  std::unordered_set<std::string>
      replicas_; // store server id of where chunk replicas is
  std::string
      lease_holder_; // primary server of chunk (server_id_ in ChunkserverInfo )
  std::chrono::steady_clock::time_point lease_expiry_{};
};

// used for check points
struct SavedChunksMetadata {
  std::uint64_t chunk_handle_{0};
  std::uint64_t chunk_version_{1}; // persistent
  std::uint64_t ref_count_{1};     // persistent
};

struct ChunkserverInfo {
  std::string server_id_;
  std::string endpoint_;
  std::string rack_id_;
  std::uint64_t disk_free_bytes_{0};
  std::chrono::steady_clock::time_point last_heartbeat_{};
  bool is_alive_{true};

  // timestamps of when new chunks were assigned to that Chunkserver
  std::deque<std::chrono::steady_clock::time_point> recent_creations_;
  std::unordered_set<std::uint64_t> hosted_chunks_;

  // Ephemeral re-replication state (not persisted)
  std::size_t active_clones_{0};
  std::vector<gfs_master::CloneCommand> pending_clones_;
};

struct InFlightClone {
  std::string target_server_id;
  std::uint64_t target_version{0};
  std::chrono::steady_clock::time_point started_at{};
};

class MasterState {
private:
  GfsConfig config_;
  std::shared_ptr<PathLockManager> path_lock_manager_;
  NamespaceTrie namespace_trie_;
  MasterOpLog oplog_;

  //  DeleteFile can guarantee unique hidden_name
  std::atomic<std::uint64_t> hidden_seq_{0};

  mutable std::mutex metadata_mutex_;
  std::unordered_map<std::uint64_t, ChunkMetadata> chunk_map_;
  std::unordered_map<std::string, ChunkserverInfo> server_map_;
  std::unordered_map<std::uint64_t, InFlightClone> in_flight_clones_;
  std::uint64_t next_chunk_handle_{1};

  static constexpr std::size_t kCreationCap = 10;
  static constexpr auto kCreationWindow = std::chrono::seconds{60};
  static constexpr std::size_t kMaxClusterClones = 16;
  static constexpr std::size_t kMaxServerClones = 4;
  static constexpr auto kCloneTimeout = std::chrono::seconds{30};

public:
  explicit MasterState(std::filesystem::path state_dir,
                       GfsConfig config = GfsConfig{})
      : config_(std::move(config)),
        path_lock_manager_(PathLockManager::create()),
        oplog_(std::move(state_dir)) {}

  // --- Metadata / replica / lease helpers (master_state_meta.cpp) ---
  void AddReplicaLocked(std::uint64_t chunk_handle, std::string server_id);
  void RemoveReplicaLocked(std::uint64_t chunk_handle, std::string server_id);
  void RemoveReplicaByEndpoint(std::uint64_t chunk_handle,
                               std::string_view endpoint);

  auto
  SelectReplicasForNewChunkLocked(std::uint64_t replication_factor,
                                  std::chrono::steady_clock::time_point now)
      -> std::expected<std::vector<std::string>, gfs_master::MasterStatus>;

  void ReapDeadChunkservers(std::chrono::steady_clock::time_point now);
  void ExpireLeases(std::chrono::steady_clock::time_point now);
  void ScheduleReReplication(std::chrono::steady_clock::time_point now);
  void RefreshChunkDerivedMetadata();
  [[nodiscard]] auto AliveServerCount() const -> std::size_t;

  // use when primary fails , to remove lease
  auto ClearLeaseIfMatch(std::uint64_t chunk_handle,
                         std::string_view primary_endpoint,
                         std::uint64_t version)
      -> std::expected<void, gfs_master::MasterStatus>;

  // --- File / namespace / heartbeat / recovery ops (master_state_ops.cpp) ---
  auto ProcessHeartbeat(const gfs_master::HeartbeatRequest &req,
                        std::chrono::steady_clock::time_point now)
      -> gfs_master::HeartbeatReply;

  // method to do op on filesystem
  auto CreateFile(const std::filesystem::path &path,
                  std::size_t replication_factor)
      -> std::expected<void, gfs_master::MasterStatus>;

  auto Mkdir(const std::filesystem::path &path)
      -> std::expected<void, gfs_master::MasterStatus>;

  auto GetFileChunks(const gfs_master::GetFileChunksRequest &req) const
      -> gfs_master::GetFileChunksReply;

  struct PrepareWriteLeaseResult {
    gfs_master::GetWriteLeaseReply reply;
    bool needs_version_sync{false};
    bool chunk_newly_allocated{false};

    // Populated when needs_cow == true (chunk_meta.ref_count_ > 1).
    bool needs_cow{false};
    std::uint64_t src_handle{0};
    std::uint64_t src_version{0};
    std::uint64_t dst_handle{0};
    std::uint64_t dst_version{1};
    std::string primary_endpoint;
    std::vector<std::string> secondary_endpoints;
    std::int64_t lease_ttl_ms{0};
  };

  /*Resolves or allocates the chunk at req.chunk_index() and grants a Primary
  write lease:
  1. Lock path ([2]: write if create_if_missing, else read) & copy FileMeta
  ([3]).
  2. If chunk_index == size() && create_if_missing: pick replicas, log
     AllocateChunkOp ([4]->[5]), insert ChunkMetadata, then append handle
     ([3]).
  3. Under [4], reuse active live lease or pick Primary, bump chunk_version_
     (SetChunkVersionOp [5]), set lease_expiry_, and flag
     needs_version_sync.*/
  auto PrepareWriteLease(const gfs_master::GetWriteLeaseRequest &req,
                         std::chrono::steady_clock::time_point now =
                             std::chrono::steady_clock::now())
      -> std::expected<PrepareWriteLeaseResult, gfs_master::GetWriteLeaseReply>;

  //  Creates an O(metadata) copy-on-write snapshot from src_path to dst_path:
  //  1. Lock both paths ([2], sorted, non-nesting) & parse non-empty segments.
  //  2. Validate dst doesn't exist yet & clone src subtree ([3]), then release
  //  [3].
  //  3. Under [4], log SnapshotOp ([5]) & increment ref_count_ on cloned
  //  chunks,
  //     then release [4].
  //  4. Rename cloned root to dst leaf and attach under dst parent ([3]).
  auto Snapshot(std::string_view src_path, std::string_view dst_path)
      -> std::expected<void, gfs_master::MasterStatus>;

  auto DeleteFile(std::string_view path,
                  std::chrono::system_clock::time_point now =
                      std::chrono::system_clock::now())
      -> std::expected<void, gfs_master::MasterStatus>;

  auto GarbageCollectHiddenFiles(std::chrono::system_clock::time_point now =
                                     std::chrono::system_clock::now())
      -> std::expected<std::size_t, gfs_master::MasterStatus>;

  auto CreateCheckpoint() -> std::expected<void, gfs_master::MasterStatus>;
  auto Recover() -> std::expected<void, gfs_master::MasterStatus>;
  auto ApplyLogEntry(const gfs_master::OpLogEntry &entry)
      -> std::expected<void, gfs_master::MasterStatus>;

  struct RevokeLeaseReturn {
    std::uint64_t chunk_handle;
    std::uint64_t new_version;
    std::vector<std::string> endpoints;
  };
  auto RevokeLeasesForSnapshot(std::string_view src_path,
                               std::chrono::steady_clock::time_point now =
                                   std::chrono::steady_clock::now())
      -> std::expected<std::vector<RevokeLeaseReturn>,
                       gfs_master::MasterStatus>;

  struct CowCommitRequest {
    std::string path;
    std::uint64_t chunk_index{0};
    std::uint64_t old_handle{0};
    std::uint64_t new_handle{0};
    std::uint64_t dst_version{1};
    std::string primary_endpoint;
    std::vector<std::string> healthy_endpoints; // Primary + healthy Secondaries
  };

  auto CommitCowChunk(const CowCommitRequest &req,
                      std::chrono::steady_clock::time_point now =
                          std::chrono::steady_clock::now())
      -> std::expected<gfs_master::GetWriteLeaseReply,
                       gfs_master::MasterStatus>;
};

} // namespace gfs
