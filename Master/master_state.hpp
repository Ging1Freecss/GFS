#pragma once

#include "common/gfs_config.hpp"
#include "gfs_master.pb.h"
#include "gfs_master_oplog.pb.h"
#include "paths/path_locks.hpp"
#include "storage/chunk_store.hpp"
#include "storage/error.hpp"
#include "storage/master_oplog.hpp"
#include "storage/namespace_trie.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <expected>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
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

  // Ephemeral state (rebuilt from Heartbeats, not persisted)
  std::unordered_set<std::string>
      replicas_;             // store server id of where chunk replicas is
  std::string lease_holder_; // primary server of chunk
  std::chrono::steady_clock::time_point lease_expiry_{};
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
  std::uint64_t next_chunk_handle_{1};

  static constexpr std::size_t kCreationCap = 10;
  static constexpr auto kCreationWindow = std::chrono::seconds{60};

public:
  explicit MasterState(std::filesystem::path state_dir,
                       GfsConfig config = GfsConfig{})
      : config_(std::move(config)),
        path_lock_manager_(PathLockManager::create()),
        oplog_(std::move(state_dir)) {}

  void AddReplicaLocked(std::uint64_t chunk_handle, std::string server_id);
  void RemoveReplicaLocked(std::uint64_t chunk_handle, std::string server_id);

public:
  auto
  SelectReplicasForNewChunkLocked(std::uint64_t replication_factor,
                                  std::chrono::steady_clock::time_point now)
      -> std::expected<std::vector<std::string>, gfs_master::MasterStatus>;

  void ReapDeadChunkservers(std::chrono::steady_clock::time_point now);
  void ExpireLeases(std::chrono::steady_clock::time_point now);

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

  auto Snapshot(std::string_view src_path, std::string_view dst_path)
      -> std::expected<void, gfs_master::MasterStatus>;
};

inline void MasterState::AddReplicaLocked(std::uint64_t chunk_handle,
                                          std::string server_id) {
  auto chunk_it = chunk_map_.find(chunk_handle);
  auto server_it = server_map_.find(server_id);
  if (chunk_it == chunk_map_.end() || server_it == server_map_.end()) {
    return;
  }

  chunk_it->second.replicas_.insert(server_id);
  server_it->second.hosted_chunks_.insert(chunk_handle);
}

inline void MasterState::RemoveReplicaLocked(std::uint64_t chunk_handle,
                                             std::string server_id) {

  if (auto it = chunk_map_.find(chunk_handle); it != chunk_map_.end()) {
    it->second.replicas_.erase(server_id);
  }

  if (auto it = server_map_.find(server_id); it != server_map_.end()) {
    it->second.hosted_chunks_.erase(chunk_handle);
  }
}

inline auto MasterState::SelectReplicasForNewChunkLocked(
    std::uint64_t replication_factor, std::chrono::steady_clock::time_point now)
    -> std::expected<std::vector<std::string>, gfs_master::MasterStatus> {

  std::vector<ChunkserverInfo *> alive;

  // we check recent creations under 60s
  for (auto &[id, server_info] : server_map_) {
    while (!server_info.recent_creations_.empty() &&
           (now - server_info.recent_creations_.front()) > kCreationWindow) {
      server_info.recent_creations_.pop_front();
    }
    if (server_info.is_alive_) {
      alive.push_back(&server_info);
    }
  }

  if (alive.size() < replication_factor || replication_factor == 0) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_NO_CHUNKSERVERS);
  }
  const std::size_t target = std::min(replication_factor, alive.size());

  auto compare_pass1 = [&, this](const ChunkserverInfo *a,
                                 const ChunkserverInfo *b) -> bool {
    const bool a_ok_cap = a->recent_creations_.size() < kCreationCap;
    const bool b_ok_cap = b->recent_creations_.size() < kCreationCap;

    // a < kCreationCap < b or b < kCreationCap < a
    if (a_ok_cap != b_ok_cap) {
      // the return statement below is equivalent to return
      // a->recent_creations_.size() < b->recent_creations_.size();
      return a_ok_cap;
    }

    // if both a,b > kCreationCap, spread burst load by fewest recent creations
    // first
    if (!a_ok_cap && !b_ok_cap &&
        a->recent_creations_.size() != b->recent_creations_.size()) {
      return a->recent_creations_.size() < b->recent_creations_.size();
    }

    // if both a and b <  kCreationCap
    // we check free disk size

    return a->disk_free_bytes_ > b->disk_free_bytes_;
  };

  std::sort(alive.begin(), alive.end(), compare_pass1);
  //  pick at most 1 server per distinct rack_id_
  std::vector<ChunkserverInfo *> chosen;
  std::vector<ChunkserverInfo *> remaining;
  std::unordered_map<std::string, std::size_t> rack_counts;
  for (ChunkserverInfo *s : alive) {
    if (chosen.size() < target && !rack_counts.contains(s->rack_id_)) {
      chosen.push_back(s);
      rack_counts[s->rack_id_] = 1;
    } else {
      remaining.push_back(s);
    }
  }

  while (chosen.size() < target && !remaining.empty()) {
    auto best_it = std::min_element(
        remaining.begin(), remaining.end(),
        [&](const ChunkserverInfo *a, const ChunkserverInfo *b) {
          const auto ra = rack_counts[a->rack_id_];
          const auto rb = rack_counts[b->rack_id_];
          if (ra != rb) {
            return ra < rb;
          }
          return compare_pass1(a, b);
        });

    ChunkserverInfo *pick = *best_it;
    chosen.push_back(pick);
    rack_counts[pick->rack_id_]++;
    remaining.erase(best_it);
  }

  std::vector<std::string> server_ids;
  for (ChunkserverInfo *s : chosen) {
    server_ids.push_back(s->server_id_);
    s->recent_creations_.push_back(now);
  }

  return server_ids;
}

inline void
MasterState::ReapDeadChunkservers(std::chrono::steady_clock::time_point now) {

  /*
    if dead server found, remove server id from the replicas it hold
    and erase hoster_chunks_
  */
  std::unique_lock<std::mutex> lk{metadata_mutex_};
  for (auto it = server_map_.begin(); it != server_map_.end(); it++) {
    if (it->second.is_alive_ &&
        now > it->second.last_heartbeat_ + config_.dead_server_timeout_) {
      ChunkserverInfo &info = it->second;
      info.is_alive_ = false;

      // erase dead server from chunk replicas
      for (std::uint64_t chunk_handle : info.hosted_chunks_) {
        if (auto chunk_it = chunk_map_.find(chunk_handle);
            chunk_it != chunk_map_.end()) {

          ChunkMetadata &chunk_meta = chunk_it->second;
          chunk_meta.replicas_.erase(info.server_id_);

          if (chunk_meta.lease_holder_ == info.server_id_) {
            chunk_meta.lease_holder_.clear();
            chunk_meta.lease_expiry_ = {};
          }
        }
      }

      info.hosted_chunks_.clear();
    }
  }
}

inline void
MasterState::ExpireLeases(std::chrono::steady_clock::time_point now) {
  std::unique_lock<std::mutex> lk{metadata_mutex_};
  for (auto &[key, meta] : chunk_map_) {
    if (!meta.lease_holder_.empty() && now >= meta.lease_expiry_) {
      meta.lease_holder_.clear();
      meta.lease_expiry_ = {};
    }
  }
}

inline auto
MasterState::ProcessHeartbeat(const gfs_master::HeartbeatRequest &req,
                              std::chrono::steady_clock::time_point now)
    -> gfs_master::HeartbeatReply {
  std::unique_lock<std::mutex> lk{metadata_mutex_};

  if (!server_map_.contains(req.server_id())) {
    server_map_[req.server_id()] =
        ChunkserverInfo{.server_id_ = req.server_id(),
                        .endpoint_ = req.endpoint(),
                        .rack_id_ = req.rack_id(),
                        .disk_free_bytes_ = req.disk_free_bytes(),
                        .last_heartbeat_ = now,
                        .is_alive_ = true};
  } else {
    ChunkserverInfo &info = server_map_[req.server_id()];
    info.endpoint_ = req.endpoint();
    info.rack_id_ = req.rack_id();
    info.disk_free_bytes_ = req.disk_free_bytes();
    info.last_heartbeat_ = now;
    info.is_alive_ = true;
  }

  gfs_master::HeartbeatReply reply;
  for (const gfs_master::ChunkReport &c : req.chunks()) {
    auto it = chunk_map_.find(c.chunk_handle());

    if (it == chunk_map_.end() || c.is_corrupted()) {
      RemoveReplicaLocked(c.chunk_handle(), req.server_id());
      reply.add_delete_chunk_handles(c.chunk_handle());
    } else if (c.chunk_version() < it->second.chunk_version_) {
      RemoveReplicaLocked(c.chunk_handle(), req.server_id());
      reply.add_delete_chunk_handles(c.chunk_handle());
    } else if (c.chunk_version() == it->second.chunk_version_) {
      AddReplicaLocked(c.chunk_handle(), req.server_id());
    } else if (c.chunk_version() > it->second.chunk_version_) {
      // TODO(Layer 5): append SetChunkVersionOp to oplog_
      it->second.chunk_version_ = c.chunk_version();
      AddReplicaLocked(c.chunk_handle(), req.server_id());
    }
  }

  for (std::uint64_t h : req.lease_extend_handles()) {
    auto it = chunk_map_.find(h);
    if (it != chunk_map_.end() && it->second.lease_holder_ == req.server_id() &&
        now < it->second.lease_expiry_) {
      it->second.lease_expiry_ = now + config_.lease_timeout_;
      reply.add_extended_lease_handles(h);
    }
  }

  reply.set_acknowledges(true);
  return reply;
}

inline auto MasterState::CreateFile(const std::filesystem::path &path,
                                    std::size_t replication_factor)
    -> std::expected<void, gfs_master::MasterStatus> {

  auto lock_res =
      path_lock_manager_->AcquireLock(path.string(), false, write_lock);

  if (!lock_res)
    return std::unexpected(ToMasterStatus(lock_res.error()));

  auto guard = std::move(lock_res.value());

  auto seg_res = ParsePathToSegment(path.string(), false);
  if (!seg_res) {
    return std::unexpected(ToMasterStatus(seg_res.error()));
  }
  if (seg_res->empty()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  const auto &segments = std::move(seg_res.value());

  if (replication_factor <= 0) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  if (auto res = namespace_trie_.ValidateCreateTarget(segments); !res) {
    return std::unexpected(res.error());
  }

  gfs_master::CreateFileOp op;
  op.set_path(std::string(path));
  op.set_replication_factor(replication_factor);
  gfs_master::OpLogEntry entry;
  *(entry.mutable_create_file()) = std::move(op);

  if (auto log_res = oplog_.Append(entry); !log_res) {
    return std::unexpected(ToMasterStatus(log_res.error()));
  }

  std::vector<std::string> parent_segment(segments.begin(), segments.end() - 1);

  std::unique_ptr<TrieNode> node{new TrieNode{
      .segment_ = segments.back(),
      .is_directory_ = false,
      .file_meta_ = FileMetadata{.replication_factor_ = replication_factor}}};

  if (auto insert_res =
          namespace_trie_.InsertNode(parent_segment, std::move(node));
      !insert_res) {
    return std::unexpected(insert_res.error());
  }

  return {};
}

inline auto MasterState::Mkdir(const std::filesystem::path &path)
    -> std::expected<void, gfs_master::MasterStatus> {
  auto lock_res =
      path_lock_manager_->AcquireLock(path.string(), false, write_lock);

  if (!lock_res)
    return std::unexpected(ToMasterStatus(lock_res.error()));

  auto guard = std::move(lock_res.value());

  auto seg_res = ParsePathToSegment(path.string(), false);
  if (!seg_res || seg_res->empty()) {
    return std::unexpected(ToMasterStatus(seg_res.error()));
  }

  const auto &segments = std::move(seg_res.value());

  if (auto valid_res = namespace_trie_.ValidateMkdirTarget(segments);
      !valid_res) {
    return std::unexpected(valid_res.error());
  }

  gfs_master::MkdirOp op;
  op.set_path(std::string(path));
  gfs_master::OpLogEntry entry;
  *(entry.mutable_mkdir()) = std::move(op);

  if (auto log_res = oplog_.Append(entry); !log_res) {
    return std::unexpected(ToMasterStatus(log_res.error()));
  }
  if (auto create_res = namespace_trie_.CreateDirectories(segments);
      !create_res) {
    return std::unexpected(create_res.error());
  }

  return {};
}

inline auto
MasterState::GetFileChunks(const gfs_master::GetFileChunksRequest &req) const
    -> gfs_master::GetFileChunksReply {
  auto lock_res = path_lock_manager_->AcquireLock(req.path(), false, read_lock);
  gfs_master::GetFileChunksReply reply;

  if (!lock_res) {
    reply.set_status(ToMasterStatus(lock_res.error()));
    reply.set_error_message("issue in parsing the path");
    return reply;
  }
  auto parse_res = ParsePathToSegment(req.path(), false);

  if (!parse_res) {
    reply.set_status(ToMasterStatus(parse_res.error()));
    reply.set_error_message("issue in parsing the path");
    return reply;
  }

  std::vector<std::string> segments = std::move(parse_res.value());

  auto meta_res = namespace_trie_.GetFileMetaCopy(segments);
  if (!meta_res) {
    reply.set_status(meta_res.error());
    reply.set_error_message("issue in GetFileMetaCopy function");
    return reply;
  }

  FileMetadata &meta = meta_res.value();

  std::uint64_t start_idx = req.start_chunk_index();

  if (start_idx >= meta.chunk_handles_.size() || req.count() == 0) {
    reply.set_status(gfs_master::MasterStatus::MASTER_NOT_FOUND);
    reply.set_error_message("out of bounds, req.start_chunk_index()");
    return reply;
  }
  std::uint64_t end_idx =
      start_idx + std::min<std::uint64_t>(
                      req.count(), meta.chunk_handles_.size() - start_idx);

  std::unique_lock<std::mutex> lk{metadata_mutex_};

  for (std::uint64_t i = start_idx; i < end_idx; i++) {
    const std::uint64_t handle = meta.chunk_handles_[i];

    auto chunk_it = chunk_map_.find(handle);
    if (chunk_it == chunk_map_.end())
      continue;

    gfs_master::ChunkLocation *loc = reply.add_chunks();

    loc->set_chunk_handle(chunk_it->second.chunk_handle_);
    loc->set_chunk_index(i);
    loc->set_chunk_version(chunk_it->second.chunk_version_);

    for (const std::string &server_id : chunk_it->second.replicas_) {
      if (auto server_it = server_map_.find(server_id);
          server_it != server_map_.end() && server_it->second.is_alive_) {

        loc->add_replica_endpoints(server_it->second.endpoint_);
      }
    }
  }
  reply.set_status(::gfs_master::MasterStatus::MASTER_OK);
  return reply;
}

inline auto
MasterState::PrepareWriteLease(const gfs_master::GetWriteLeaseRequest &req,
                               std::chrono::steady_clock::time_point now)
    -> std::expected<PrepareWriteLeaseResult, gfs_master::GetWriteLeaseReply> {

  using LockType = std::expected<NamespaceLockGuard, StorageError>;
  std::optional<LockType> lock{std::nullopt};

  gfs_master::GetWriteLeaseReply error_reply;
  PrepareWriteLeaseResult reply;

  if (req.create_if_missing()) {
    lock = path_lock_manager_->AcquireLock(req.path(), false, write_lock);
  } else {
    lock = path_lock_manager_->AcquireLock(req.path(), false, read_lock);
  }

  if (!(*lock)) {
    error_reply.set_status(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    error_reply.set_error_message("error in aquiring locks on path ");
    return std::unexpected(error_reply);
  }

  auto segment_res = ParsePathToSegment(req.path(), false);

  if (!segment_res) {
    error_reply.set_status(ToMasterStatus(segment_res.error()));
    error_reply.set_error_message("error in parsing to segments");
    return std::unexpected(error_reply);
  }

  std::vector<std::string> segments = std::move(segment_res.value());

  // read file meta thne check chunk meta
  auto meta_res = namespace_trie_.GetFileMetaCopy(segments);

  if (!meta_res) {
    error_reply.set_status(meta_res.error());
    error_reply.set_error_message("error in getting file meta data");
    return std::unexpected(error_reply);
  }

  FileMetadata &file_meta = meta_res.value();

  if (req.chunk_index() > file_meta.chunk_handles_.size()) {
    error_reply.set_status(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    error_reply.set_error_message("chunk index > total number of chunks");
    return std::unexpected(error_reply);
  }

  if (req.chunk_index() == file_meta.chunk_handles_.size() &&
      !req.create_if_missing()) {
    error_reply.set_status(gfs_master::MasterStatus::MASTER_NOT_FOUND);
    error_reply.set_error_message(
        "chunk index == total number of chunks , but not to create new chunk");
    return std::unexpected(error_reply);
  }

  std::uint64_t chunk_handle{};

  if (req.chunk_index() < file_meta.chunk_handles_.size()) {
    chunk_handle = file_meta.chunk_handles_[req.chunk_index()];
  } else {
    std::unique_lock<std::mutex> lk{metadata_mutex_};

    auto replicas_res =
        SelectReplicasForNewChunkLocked(file_meta.replication_factor_, now);

    if (!replicas_res) {
      error_reply.set_status(replicas_res.error());
      error_reply.set_error_message(
          "issue in getting chunk server for the new chunk");
      return std::unexpected(error_reply);
    }

    chunk_handle = next_chunk_handle_++;

    gfs_master::AllocateChunkOp op;
    op.set_chunk_index(req.chunk_index());
    op.set_file_path(req.path());
    op.set_next_chunk_handle(next_chunk_handle_);
    op.set_chunk_handle(chunk_handle);
    gfs_master::OpLogEntry entry;
    *(entry.mutable_allocate_chunk()) = std::move(op);

    auto append_res = oplog_.Append(entry);

    if (!append_res) {
      next_chunk_handle_--;
      error_reply.set_status(ToMasterStatus(append_res.error()));
      error_reply.set_error_message("issue in appending to WAL");
      return std::unexpected(error_reply);
    }

    chunk_map_[chunk_handle] = ChunkMetadata{
        .chunk_handle_ = chunk_handle, .chunk_version_ = 1, .ref_count_ = 1};

    for (const std::string &sid : *replicas_res) {
      /**
        SelectReplicasForNewChunkLocked only picks from servers already in
        server_map_ (is_alive_ == true),
      */
      AddReplicaLocked(chunk_handle, sid);
    }
    lk.unlock();

    auto append_trie_res =
        namespace_trie_.AppendChunkHandle(segments, chunk_handle);
    if (!append_trie_res) {
      error_reply.set_status(append_trie_res.error());
      error_reply.set_error_message("issue in appending to trie");
      return std::unexpected(error_reply);
    }
    reply.chunk_newly_allocated = true;
  }

  std::unique_lock<std::mutex> lk{metadata_mutex_};

  ChunkMetadata &chunk_meta = chunk_map_.at(chunk_handle);
  std::vector<std::string> alive_replicas;

  for (const auto &sid : chunk_meta.replicas_) {
    if (auto it = server_map_.find(sid);
        it != server_map_.end() && it->second.is_alive_) {
      alive_replicas.push_back(sid);
    }
  }

  if (alive_replicas.empty()) {
    error_reply.set_status(gfs_master::MasterStatus::MASTER_NO_CHUNKSERVERS);
    error_reply.set_error_message("no live replicas");
    return std::unexpected(error_reply);
  }

  std::string primary_id{};
  std::uint64_t chunk_version = chunk_meta.chunk_version_;

  if (!chunk_meta.lease_holder_.empty() && now < chunk_meta.lease_expiry_ &&
      server_map_[chunk_meta.lease_holder_].is_alive_) {
    primary_id = chunk_meta.lease_holder_;
    reply.needs_version_sync = false;
  } else {
    primary_id = alive_replicas.front();
    chunk_version++;

    gfs_master::SetChunkVersionOp op;
    op.set_chunk_handle(chunk_handle);
    op.set_new_version(chunk_version);
    gfs_master::OpLogEntry entry;
    *(entry.mutable_set_chunk_version()) = std::move(op);

    if (auto append_res = oplog_.Append(entry); !append_res) {
      error_reply.set_status(ToMasterStatus(append_res.error()));
      error_reply.set_error_message("issue in appending to WAL");
      return std::unexpected(error_reply);
    }

    chunk_meta.chunk_version_ = chunk_version;
    chunk_meta.lease_holder_ = primary_id;
    chunk_meta.lease_expiry_ = now + config_.lease_timeout_;

    reply.needs_version_sync = true;
  }

  reply.reply.set_status(gfs_master::MasterStatus::MASTER_OK);
  reply.reply.set_chunk_handle(chunk_handle);
  reply.reply.set_chunk_version(chunk_meta.chunk_version_);
  reply.reply.set_primary_endpoint(server_map_.at(primary_id).endpoint_);

  for (const std::string &sid : alive_replicas) {
    if (sid != primary_id) {
      reply.reply.add_secondary_endpoint(server_map_.at(sid).endpoint_);
    }
  }

  const auto ttl_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          chunk_meta.lease_expiry_ - now)
                          .count();
  reply.reply.set_lease_ttl_ms(ttl_ms);

  return reply;
}

inline auto MasterState::Snapshot(std::string_view src_path,
                                  std::string_view dst_path)
    -> std::expected<void, gfs_master::MasterStatus> {

  auto lock_res =
      path_lock_manager_->AcquireLock(src_path, dst_path, false, snapshot_lock);

  if (!lock_res) {
    return std::unexpected(ToMasterStatus(lock_res.error()));
  }
  auto src_segment_res = ParsePathToSegment(src_path, false);
  auto dst_segment_res = ParsePathToSegment(dst_path, false);

  if (!src_segment_res || !dst_segment_res) {
    return std::unexpected(ToMasterStatus(StorageError::InvalidArgument));
  }

  std::vector<std::string> src_segments = std::move(src_segment_res.value());
  std::vector<std::string> dst_segments = std::move(dst_segment_res.value());

  if (src_segments.empty() || dst_segments.empty()) {
    return std::unexpected(ToMasterStatus(StorageError::InvalidArgument));
  }

  if (auto res = namespace_trie_.ValidateCreateTarget(dst_segments); !res) {
    return std::unexpected(res.error());
  }

  auto clone_res = namespace_trie_.CloneSubtree(src_segments);

  if (!clone_res) {
    return std::unexpected(clone_res.error());
  }

  auto &[cloned_root, collected_chunks] = *clone_res;

  std::unique_lock<std::mutex> lk{metadata_mutex_};

  gfs_master::SnapshotOp op;
  op.set_dst_path(std::string(dst_path));
  op.set_src_path(std::string(src_path));

  gfs_master::OpLogEntry entry;
  *(entry.mutable_snapshot()) = std::move(op);

  auto append_res = oplog_.Append(entry);

  if (!append_res) {
    return std::unexpected(ToMasterStatus(append_res.error()));
  }

  for (std::uint64_t h : collected_chunks) {
    if (auto it = chunk_map_.find(h); it != chunk_map_.end()) {
      it->second.ref_count_++;
    }
  }
  lk.unlock();
  /*
  REFER TO THIS DIAGRAM
    Snapshot("/data/logs", "/backups/logs_v1") (dst_segments = ["backups",
    "logs_v1"])

1. After CloneSubtree(["data", "logs"]):
   Trie (before attach)                  Detached cloned_root (in local var)
   ────────────────────                  ───────────────────────────────────
   "/"                                   TrieNode { segment_: "logs" }
    ├── "data"                             ├── "app.log"  (chunks: [10, 11])
    │    └── "logs" (original)             └── "err.log"  (chunks: [12])
    └── "backups"  ◄── dst_parent_segments = ["backups"]

2. Rename root of clone to dst_segments.back():
   cloned_root->segment_ = "logs_v1";

3. InsertNode(["backups"], std::move(cloned_root)):
   "/"
    ├── "data"
    │    └── "logs" (original)
    └── "backups"
         └── "logs_v1"  ◄── attached under "backups"!
              ├── "app.log"  (chunks: [10, 11], ref_count_ now >= 2)
              └── "err.log"  (chunks: [12],     ref_count_ now >= 2)
  */

  std::vector<std::string> dst_dir_tree{dst_segments.begin(),
                                        dst_segments.end() - 1};

  cloned_root->segment_ = dst_segments.back();
  if (auto res =
          namespace_trie_.InsertNode(dst_dir_tree, std::move(cloned_root));
      !res) {
    return std::unexpected(res.error());
  }

  return {};
}
} // namespace gfs