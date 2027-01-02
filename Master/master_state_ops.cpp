#include "gfs_master.pb.h"
#include "gfs_master_oplog.pb.h"
#include "master_state.hpp"
#include "paths/path_locks.hpp"
#include "storage/chunk_store.hpp"
#include "storage/namespace_trie.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace gfs {

auto MasterState::ProcessHeartbeat(const gfs_master::HeartbeatRequest &req,
                                   std::chrono::steady_clock::time_point now)
    -> gfs_master::HeartbeatReply {
  std::unique_lock<std::mutex> lk{metadata_mutex_};

  if (!server_map_.contains(req.server_id())) {
    // Unknown server (e.g. Master just restarted from OpLog) sending a routine
    // empty heartbeat: NACK so it immediately resends a full chunk report to
    // rebuild the Master's ephemeral chunk_handle -> replicas map.
    if (!req.is_full_report()) {
      gfs_master::HeartbeatReply nack;
      nack.set_acknowledges(false);
      return nack;
    }
    server_map_[req.server_id()] =
        ChunkserverInfo{.server_id_ = req.server_id(),
                        .endpoint_ = req.endpoint(),
                        .rack_id_ = req.rack_id(),
                        .disk_free_bytes_ = req.disk_free_bytes(),
                        .last_heartbeat_ = now,
                        .is_alive_ = true};
  } else {
    ChunkserverInfo &info = server_map_[req.server_id()];
    // If a previously reaped server wakes up (e.g. after SIGSTOP / partition)
    // and sends a routine empty heartbeat, reject with acknowledges=false so
    // it immediately resends a full chunk report for stale GC & replica sync.
    if (!info.is_alive_ && !req.is_full_report()) {
      gfs_master::HeartbeatReply nack;
      nack.set_acknowledges(false);
      return nack;
    }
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
      // corrupt or not found
      RemoveReplicaLocked(c.chunk_handle(), req.server_id());
      reply.add_delete_chunk_handles(c.chunk_handle());

    } else if (c.chunk_version() < it->second.chunk_version_) {
      // stale version
      RemoveReplicaLocked(c.chunk_handle(), req.server_id());
      reply.add_delete_chunk_handles(c.chunk_handle());
      if (auto cf = in_flight_clones_.find(c.chunk_handle());
          cf != in_flight_clones_.end() &&
          cf->second.target_server_id == req.server_id()) {
        in_flight_clones_.erase(cf);
        if (auto &s_info = server_map_[req.server_id()];
            s_info.active_clones_ > 0) {
          s_info.active_clones_--;
        }
      }

    } else if (c.chunk_version() == it->second.chunk_version_) {
      // just insert, if already there not a issue to use AddReplicaLocked
      AddReplicaLocked(c.chunk_handle(), req.server_id());

      // remove from in_flight_clones_ as target chunkserver
      // has clone the chunk
      if (auto cf = in_flight_clones_.find(c.chunk_handle());
          cf != in_flight_clones_.end() &&
          cf->second.target_server_id == req.server_id()) {
        in_flight_clones_.erase(cf);
        if (auto &s_info = server_map_[req.server_id()];
            s_info.active_clones_ > 0) {
          s_info.active_clones_--;
        }
      }
    } else if (c.chunk_version() > it->second.chunk_version_) {

      // master has stale version, so change the chunk_version also add this in
      // op_log
      gfs_master::OpLogEntry entry;
      entry.mutable_set_chunk_version()->set_chunk_handle(c.chunk_handle());
      entry.mutable_set_chunk_version()->set_new_version(c.chunk_version());

      if (oplog_.Append(entry).has_value()) {
        it->second.chunk_version_ = c.chunk_version();
        AddReplicaLocked(c.chunk_handle(), req.server_id());

        // remove from in_flight_clones_ as target chunkserver
        // has clone the chunk
        if (auto cf = in_flight_clones_.find(c.chunk_handle());
            cf != in_flight_clones_.end() &&
            cf->second.target_server_id == req.server_id()) {
          in_flight_clones_.erase(cf);
          if (auto &s_info = server_map_[req.server_id()];
              s_info.active_clones_ > 0) {
            s_info.active_clones_--;
          }
        }
      }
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

  // Deliver any queued clone commands piggybacked on this HeartbeatReply.
  if (auto s_it = server_map_.find(req.server_id());
      s_it != server_map_.end() && !s_it->second.pending_clones_.empty()) {
    for (auto &cmd : s_it->second.pending_clones_) {
      *reply.add_clone_commands() = std::move(cmd);
    }
    s_it->second.pending_clones_.clear();
  }

  reply.set_acknowledges(true);
  return reply;
}

auto MasterState::CreateFile(const std::filesystem::path &path,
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

auto MasterState::Mkdir(const std::filesystem::path &path)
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

auto MasterState::GetFileChunks(const gfs_master::GetFileChunksRequest &req)
    const -> gfs_master::GetFileChunksReply {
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

auto MasterState::RevokeLeasesForSnapshot(
    std::string_view src_path, std::chrono::steady_clock::time_point now)
    -> std::expected<std::vector<RevokeLeaseReturn>, gfs_master::MasterStatus> {
  auto lock_res = path_lock_manager_->AcquireLock(src_path, false, read_lock);
  if (!lock_res) {
    return std::unexpected(ToMasterStatus(lock_res.error()));
  }

  auto res_chunks_array = namespace_trie_.CollectAllChunksFromPath(src_path);
  if (!res_chunks_array) {
    return std::unexpected(res_chunks_array.error());
  }

  auto chunks_array = std::move(res_chunks_array.value());
  std::vector<RevokeLeaseReturn> revoke_leases;
  for (auto chunk_handle : chunks_array) {
    std::unique_lock<std::mutex> lk{metadata_mutex_};
    auto chunk_it = chunk_map_.find(chunk_handle);
    if (chunk_it == chunk_map_.end()) {
      continue;
    }

    ChunkMetadata &meta = chunk_it->second;
    if (meta.lease_holder_.empty() || now >= meta.lease_expiry_) {
      continue;
    }

    const std::uint64_t next_version = meta.chunk_version_ + 1;
    gfs_master::OpLogEntry entry;
    entry.mutable_set_chunk_version()->set_chunk_handle(meta.chunk_handle_);
    entry.mutable_set_chunk_version()->set_new_version(next_version);

    if (auto append_res = oplog_.Append(entry); !append_res) {
      return std::unexpected(ToMasterStatus(append_res.error()));
    }

    meta.lease_holder_.clear();
    meta.lease_expiry_ = {};
    meta.chunk_version_ = next_version;

    RevokeLeaseReturn e;
    e.chunk_handle = meta.chunk_handle_;
    e.new_version = meta.chunk_version_;
    for (const std::string &sid : meta.replicas_) {
      if (auto s_it = server_map_.find(sid);
          s_it != server_map_.end() && s_it->second.is_alive_) {
        e.endpoints.push_back(s_it->second.endpoint_);
      }
    }

    revoke_leases.push_back(std::move(e));
  }

  return revoke_leases;
}

auto MasterState::PrepareWriteLease(const gfs_master::GetWriteLeaseRequest &req,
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

    chunk_map_[chunk_handle] = ChunkMetadata{.chunk_handle_ = chunk_handle,
                                             .chunk_version_ = 1,
                                             .ref_count_ = 1,
                                             .target_replication_factor_ =
                                                 file_meta.replication_factor_,
                                             .is_deleted_ = false};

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

  // Copy-on-Write: if the chunk is shared by a snapshot (ref_count_ > 1),
  // reserve a new handle and let MasterServer fan out CopyChunkLocal before
  // CommitCowChunk() swaps the trie pointer and decrements ref_count_.
  if (chunk_meta.ref_count_ > 1) {
    const std::string primary_id = alive_replicas.front();
    const std::uint64_t new_handle = next_chunk_handle_++;

    reply.needs_cow = true;
    reply.src_handle = chunk_handle;
    reply.src_version = chunk_meta.chunk_version_;
    reply.dst_handle = new_handle;
    reply.dst_version = 1;
    reply.primary_endpoint = server_map_.at(primary_id).endpoint_;
    for (const std::string &sid : alive_replicas) {
      if (sid != primary_id) {
        reply.secondary_endpoints.push_back(server_map_.at(sid).endpoint_);
      }
    }
    reply.lease_ttl_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             config_.lease_timeout_)
                             .count();
    return reply;
  }

  std::string primary_id{};
  std::uint64_t chunk_version = chunk_meta.chunk_version_;

  if (!chunk_meta.lease_holder_.empty() && now < chunk_meta.lease_expiry_ &&
      server_map_[chunk_meta.lease_holder_].is_alive_) {
    primary_id = chunk_meta.lease_holder_;
    reply.needs_version_sync = false;
  } else {
    primary_id = alive_replicas.front();

    // since if chunk newly allocated we have version 1
    // then this code immediately increase it
    if (!reply.chunk_newly_allocated) {
      chunk_version++;
    }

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

    // update chunk_map_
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

auto MasterState::Snapshot(std::string_view src_path, std::string_view dst_path)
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

auto MasterState::DeleteFile(std::string_view path,
                             std::chrono::system_clock::time_point now)
    -> std::expected<void, gfs_master::MasterStatus> {

  auto write_lk = path_lock_manager_->AcquireLock(path, false, write_lock);
  if (!write_lk) {
    return std::unexpected(ToMasterStatus(write_lk.error()));
  }
  auto parse_res = ParsePathToSegment(path, false);

  if (!parse_res) {
    return std::unexpected(ToMasterStatus(parse_res.error()));
  }

  std::vector<std::string> segments = std::move(parse_res.value());

  if (auto res = namespace_trie_.Exist(segments); !res) {
    return std::unexpected(res.error());
  }

  std::string hidden_name = "";
  const auto deleted_at_epoch_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          now.time_since_epoch())
          .count();

  for (auto &s : segments) {
    hidden_name += s;
    hidden_name += "_";
  }
  const std::uint64_t seq = hidden_seq_.fetch_add(1, std::memory_order_relaxed);
  hidden_name += std::to_string(deleted_at_epoch_ms);
  hidden_name += "_";
  hidden_name += std::to_string(seq);

  gfs_master::DeleteFileOp op;
  op.set_hidden_name(hidden_name);
  op.set_deleted_at_epoch_ms(deleted_at_epoch_ms);
  op.set_path(std::string(path));
  gfs_master::OpLogEntry entry;
  *(entry.mutable_delete_file()) = std::move(op);

  if (auto append_res = oplog_.Append(entry); !append_res) {
    return std::unexpected(ToMasterStatus(append_res.error()));
  }

  if (auto res = namespace_trie_.MoveTohidden(segments, hidden_name, now);
      !res) {
    return std::unexpected(res.error());
  }
  RefreshChunkDerivedMetadata();
  return {};
}

auto MasterState::GarbageCollectHiddenFiles(
    std::chrono::system_clock::time_point now)
    -> std::expected<std::size_t, gfs_master::MasterStatus> {

  std::chrono::system_clock::time_point cutoff =
      now - config_.hidden_file_retention_;

  std::vector<std::string> expired =
      namespace_trie_.CollectExpiredHidden(cutoff);
  std::size_t erased_count = 0;

  for (auto &hidden_name : expired) {
    gfs_master::EraseHiddenOp op;
    op.set_hidden_name(hidden_name);
    gfs_master::OpLogEntry entry;
    *(entry.mutable_erase_hidden()) = std::move(op);

    if (auto res = oplog_.Append(entry); !res) {
      return std::unexpected(ToMasterStatus(res.error()));
    }

    auto res = namespace_trie_.EraseHidden(hidden_name);
    if (!res) {
      return std::unexpected(res.error());
    }

    {
      std::unique_lock<std::mutex> lk{metadata_mutex_};
      const std::vector<std::uint64_t> &erase_chunk_handles = res.value();

      for (std::uint64_t chunk_handle : erase_chunk_handles) {
        auto it = chunk_map_.find(chunk_handle);

        if (it == chunk_map_.end())
          continue;

        if (it->second.ref_count_ > 0) {
          it->second.ref_count_--;
        }

        if (it->second.ref_count_ == 0) {
          for (auto &sid : it->second.replicas_) {
            if (auto it_sid = server_map_.find(sid);
                it_sid != server_map_.end()) {
              it_sid->second.hosted_chunks_.erase(chunk_handle);
            }
          }

          chunk_map_.erase(it);
        }
      }
    }
    ++erased_count;
  }

  return erased_count;
}

auto MasterState::CreateCheckpoint()
    -> std::expected<void, gfs_master::MasterStatus> {
  std::uint64_t saved_chunk_next_handle{0};
  std::vector<SavedChunksMetadata> saved_chunks;
  std::vector<CheckpointTrieNodeRecord> saved_nodes;
  std::uint64_t covered_seq{0};

  NamespaceTrie::OpLogFunc func =
      [&](const std::vector<CheckpointTrieNodeRecord> &nodes)
      -> std::expected<void, gfs_master::MasterStatus> {
    std::unique_lock<std::mutex> lk{metadata_mutex_};

    saved_chunk_next_handle = next_chunk_handle_;
    saved_chunks.reserve(chunk_map_.size());
    for (const auto &[_, chunk_meta] : chunk_map_) {
      saved_chunks.push_back(
          SavedChunksMetadata{.chunk_handle_ = chunk_meta.chunk_handle_,
                              .chunk_version_ = chunk_meta.chunk_version_,
                              .ref_count_ = chunk_meta.ref_count_});
    }

    auto rot_res = oplog_.RotateToNextSeq();
    if (!rot_res) {
      return std::unexpected(ToMasterStatus(rot_res.error()));
    }

    covered_seq = rot_res.value();
    saved_nodes = nodes;
    return {};
  };

  if (auto res = namespace_trie_.ExportDfsAndRun(func); !res) {
    return std::unexpected(res.error());
  }

  gfs_master::MasterCheckpoint ckpt;
  ckpt.set_checkpoint_oplog_seq(covered_seq);
  ckpt.set_next_chunk_handle(saved_chunk_next_handle);

  for (const auto &c : saved_chunks) {
    auto *proto_chunk = ckpt.add_chunks();
    proto_chunk->set_chunk_handle(c.chunk_handle_);
    proto_chunk->set_chunk_version(c.chunk_version_);
    proto_chunk->set_ref_count(c.ref_count_);
  }

  for (const auto &node : saved_nodes) {
    auto *proto_node = ckpt.add_nodes();
    proto_node->set_segment(node.segment_);
    proto_node->set_is_directory(node.is_directory_);
    proto_node->set_child_count(node.child_count_);

    const auto hidden_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            node.hidden_deleted_at_.time_since_epoch())
            .count();
    proto_node->set_hidden_deleted_at_epoch_ms(hidden_ms);

    if (node.file_meta_.has_value()) {
      auto *meta = proto_node->mutable_file_meta_data();
      meta->set_replication_factor(node.file_meta_->replication_factor_);
      for (std::uint64_t handle : node.file_meta_->chunk_handles_) {
        meta->add_chunk_handles(handle);
      }
      meta->set_is_deleted(node.file_meta_->is_deleted_);
      const auto deleted_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              node.file_meta_->deleted_at_.time_since_epoch())
              .count();
      meta->set_deleted_at_epoch_ms(deleted_ms);
    }
  }

  if (auto save_res = oplog_.SaveCheckpoint(ckpt); !save_res) {
    return std::unexpected(ToMasterStatus(save_res.error()));
  }

  if (auto prune_res = oplog_.DeleteSegmentsUpTo(covered_seq); !prune_res) {
    return std::unexpected(ToMasterStatus(prune_res.error()));
  }

  return {};
}

auto MasterState::Recover() -> std::expected<void, gfs_master::MasterStatus> {
  auto ckpt_res = oplog_.LoadCheckpoint();
  if (!ckpt_res) {
    return std::unexpected(ToMasterStatus(ckpt_res.error()));
  }

  std::uint64_t base_seq = 0;

  if (ckpt_res->has_value()) {
    const gfs_master::MasterCheckpoint &ckpt = ckpt_res->value();
    std::vector<CheckpointTrieNodeRecord> records;
    records.reserve(static_cast<std::size_t>(ckpt.nodes_size()));

    for (const auto &node : ckpt.nodes()) {
      CheckpointTrieNodeRecord rec;
      rec.segment_ = node.segment();
      rec.is_directory_ = node.is_directory();
      rec.child_count_ = node.child_count();
      rec.hidden_deleted_at_ = std::chrono::system_clock::time_point{
          std::chrono::milliseconds{node.hidden_deleted_at_epoch_ms()}};

      if (!node.is_directory() || node.has_file_meta_data()) {
        const auto &pm = node.file_meta_data();
        FileMetadata fm;
        fm.replication_factor_ = pm.replication_factor();
        fm.chunk_handles_.assign(pm.chunk_handles().begin(),
                                 pm.chunk_handles().end());
        fm.is_deleted_ = pm.is_deleted();
        fm.deleted_at_ = std::chrono::system_clock::time_point{
            std::chrono::milliseconds{pm.deleted_at_epoch_ms()}};
        rec.file_meta_ = std::move(fm);
      }

      records.push_back(std::move(rec));
    }

    if (auto rebuild_res = namespace_trie_.RebuildFromDfs(records);
        !rebuild_res) {
      return std::unexpected(rebuild_res.error());
    }

    {
      std::unique_lock<std::mutex> lk{metadata_mutex_};
      chunk_map_.clear();
      next_chunk_handle_ = ckpt.next_chunk_handle();
      for (const auto &c : ckpt.chunks()) {
        chunk_map_[c.chunk_handle()] = ChunkMetadata{
            .chunk_handle_ = c.chunk_handle(),
            .chunk_version_ = c.chunk_version(),
            .ref_count_ = c.ref_count(),
        };
      }
    }

    base_seq = ckpt.checkpoint_oplog_seq();
  }

  if (auto del_res = oplog_.DeleteSegmentsUpTo(base_seq); !del_res) {
    return std::unexpected(ToMasterStatus(del_res.error()));
  }

  auto seqs_res = oplog_.ListLogSequences();
  if (!seqs_res) {
    return std::unexpected(ToMasterStatus(seqs_res.error()));
  }

  for (std::uint64_t seq : *seqs_res) {
    auto replay_res = oplog_.ReplaySegment(
        seq,
        [this](const gfs_master::OpLogEntry &e)
            -> std::expected<void, StorageError> {
          if (auto r = ApplyLogEntry(e); !r) {
            return std::unexpected(StorageError::MetaCorrupted);
          }
          return {};
        });
    if (!replay_res) {
      return std::unexpected(ToMasterStatus(replay_res.error()));
    }
  }

  oplog_.SetCurrentSeq(seqs_res->empty() ? (base_seq + 1) : seqs_res->back());
  RefreshChunkDerivedMetadata();
  return {};
}

void MasterState::RefreshChunkDerivedMetadata() {
  auto derived = namespace_trie_.CollectChunkDerivedInfo();
  std::unique_lock<std::mutex> lk{metadata_mutex_};
  for (auto &[handle, meta] : chunk_map_) {
    if (auto it = derived.find(handle); it != derived.end()) {
      if (it->second.target_replication_factor > 0) {
        meta.target_replication_factor_ = it->second.target_replication_factor;
      }
      meta.is_deleted_ = !it->second.has_live_ref;
    } else {
      meta.is_deleted_ = true;
    }
  }
}

auto MasterState::ApplyLogEntry(const gfs_master::OpLogEntry &entry)
    -> std::expected<void, gfs_master::MasterStatus> {

  if (entry.has_mkdir()) {
    auto parse_segment_res = ParsePathToSegment(entry.mkdir().path(), false);

    if (!parse_segment_res)
      return std::unexpected(ToMasterStatus(parse_segment_res.error()));

    if (auto res = namespace_trie_.CreateDirectories(parse_segment_res.value());
        !res) {
      return std::unexpected(res.error());
    }

    return {};
  } else if (entry.has_create_file()) {
    auto parse_segment_res =
        ParsePathToSegment(entry.create_file().path(), false);
    if (!parse_segment_res)
      return std::unexpected(ToMasterStatus(parse_segment_res.error()));

    std::vector<std::string> segments = std::move(parse_segment_res.value());

    if (segments.empty())
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);

    std::vector<std::string> parent_segment(segments.begin(),
                                            segments.end() - 1);

    std::unique_ptr<TrieNode> node{new TrieNode{
        .segment_ = segments.back(),
        .is_directory_ = false,
        .file_meta_ = FileMetadata{
            .replication_factor_ = entry.create_file().replication_factor()}}};

    if (auto insert_res =
            namespace_trie_.InsertNode(parent_segment, std::move(node));
        !insert_res) {
      return std::unexpected(insert_res.error());
    }

    return {};
  } else if (entry.has_delete_file()) {
    auto parse_segment_res =
        ParsePathToSegment(entry.delete_file().path(), false);

    if (!parse_segment_res)
      return std::unexpected(ToMasterStatus(parse_segment_res.error()));
    std::vector<std::string> segments = std::move(parse_segment_res.value());

    const std::chrono::system_clock::time_point deleted_at{
        std::chrono::milliseconds{entry.delete_file().deleted_at_epoch_ms()}};

    if (auto res = namespace_trie_.MoveTohidden(
            segments, entry.delete_file().hidden_name(), deleted_at);
        !res) {
      return std::unexpected(res.error());
    }
    return {};
  } else if (entry.has_erase_hidden()) {
    auto res = namespace_trie_.EraseHidden(entry.erase_hidden().hidden_name());

    if (res) {
      std::vector<std::uint64_t> erase_chunk_handles = res.value();

      for (std::uint64_t chunk_handle : erase_chunk_handles) {
        auto it = chunk_map_.find(chunk_handle);

        if (it == chunk_map_.end())
          continue;

        if (it->second.ref_count_ > 0) {
          it->second.ref_count_--;
        }

        if (it->second.ref_count_ == 0) {
          for (auto &sid : it->second.replicas_) {
            if (auto it_sid = server_map_.find(sid);
                it_sid != server_map_.end()) {
              it_sid->second.hosted_chunks_.erase(chunk_handle);
            }
          }

          chunk_map_.erase(it);
        }
      }

      return {};
    }
    return std::unexpected(res.error());

  } else if (entry.has_snapshot()) {
    std::string dst_path = std::move(entry.snapshot().dst_path());
    std::string src_path = std::move(entry.snapshot().src_path());

    auto src_segment_res = ParsePathToSegment(src_path, false);
    auto dst_segment_res = ParsePathToSegment(dst_path, false);

    if (!src_segment_res || !dst_segment_res) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    }

    std::vector<std::string> src_segments = std::move(src_segment_res.value());
    std::vector<std::string> dst_segments = std::move(dst_segment_res.value());

    if (src_segments.empty() || dst_segments.empty()) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    }

    auto clone_res = namespace_trie_.CloneSubtree(src_segments);

    if (!clone_res)
      return std::unexpected(clone_res.error());

    auto &[cloned_root, collected_chunks] = *clone_res;

    for (std::uint64_t h : collected_chunks) {
      if (auto it = chunk_map_.find(h); it != chunk_map_.end()) {
        it->second.ref_count_++;
      }
    }

    std::vector<std::string> dst_dir_tree{dst_segments.begin(),
                                          dst_segments.end() - 1};

    cloned_root->segment_ = dst_segments.back();
    if (auto res =
            namespace_trie_.InsertNode(dst_dir_tree, std::move(cloned_root));
        !res) {
      return std::unexpected(res.error());
    }

    return {};
  } else if (entry.has_allocate_chunk()) {
    std::uint64_t chunk_handle = entry.allocate_chunk().chunk_handle();
    std::uint64_t next_chunk_handle =
        entry.allocate_chunk().next_chunk_handle();

    std::string file_path = std::move(entry.allocate_chunk().file_path());
    auto parse_segment_res = ParsePathToSegment(file_path, false);

    if (!parse_segment_res)
      return std::unexpected(ToMasterStatus(parse_segment_res.error()));

    std::vector<std::string> segments = std::move(parse_segment_res.value());

    auto meta_copy = namespace_trie_.GetFileMetaCopy(segments);
    const std::uint64_t target_rf = meta_copy.has_value()
                                        ? meta_copy->replication_factor_
                                        : config_.replication_factor_;

    chunk_map_[chunk_handle] =
        ChunkMetadata{.chunk_handle_ = chunk_handle,
                      .chunk_version_ = 1,
                      .ref_count_ = 1,
                      .target_replication_factor_ = target_rf,
                      .is_deleted_ = false};

    next_chunk_handle_ = std::max(next_chunk_handle_, next_chunk_handle);

    auto append_trie_res =
        namespace_trie_.AppendChunkHandle(segments, chunk_handle);

    if (!append_trie_res) {
      return std::unexpected(append_trie_res.error());
    }
    return {};
  } else if (entry.has_set_chunk_version()) {
    std::uint64_t chunk_handle = entry.set_chunk_version().chunk_handle();
    std::uint64_t chunk_version = entry.set_chunk_version().new_version();

    if (auto it = chunk_map_.find(chunk_handle); it != chunk_map_.end()) {
      it->second.chunk_version_ = chunk_version;
    } else {
      return std::unexpected(gfs_master::MasterStatus::MASTER_NOT_FOUND);
    }
    return {};
  } else if (entry.has_replace_chunk()) {

    std::string file_path = entry.replace_chunk().file_path();

    auto parse_segment_res = ParsePathToSegment(file_path, false);

    if (!parse_segment_res)
      return std::unexpected(ToMasterStatus(parse_segment_res.error()));

    std::vector<std::string> segments = std::move(parse_segment_res.value());
    std::expected<FileMetadata, gfs_master::MasterStatus> file_meta_res =
        namespace_trie_.GetFileMetaCopy(segments);

    if (!file_meta_res) {
      return std::unexpected(file_meta_res.error());
    }

    FileMetadata file_meta = file_meta_res.value();

    std::uint64_t chunk_index = entry.replace_chunk().chunk_index();
    std::uint64_t old_handle = entry.replace_chunk().old_handle();
    std::uint64_t new_handle = entry.replace_chunk().new_handle();
    std::uint64_t next_chunk_handle = entry.replace_chunk().next_chunk_handle();

    if (auto it = chunk_map_.find(old_handle);
        it != chunk_map_.end() && it->second.ref_count_ > 0) {
      it->second.ref_count_--;
    }
    ChunkMetadata meta;
    meta.chunk_handle_ = new_handle;
    meta.chunk_version_ = 1;
    meta.ref_count_ = 1;
    meta.target_replication_factor_ = file_meta.replication_factor_;
    meta.is_deleted_ = false;
    chunk_map_[new_handle] = std::move(meta);
    next_chunk_handle_ = std::max(next_chunk_handle_, next_chunk_handle);

    std::expected<void, gfs_master::MasterStatus> replace_chunk_res =
        namespace_trie_.ReplaceChunkHandle(segments, chunk_index, old_handle,
                                           new_handle);

    if (!replace_chunk_res) {
      return std::unexpected(replace_chunk_res.error());
    }

    return {};
  }
  return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
}

auto MasterState::CommitCowChunk(const CowCommitRequest &req,
                                 std::chrono::steady_clock::time_point now)
    -> std::expected<gfs_master::GetWriteLeaseReply, gfs_master::MasterStatus> {

  std::expected<NamespaceLockGuard, StorageError> write_lk =
      path_lock_manager_->AcquireLock(req.path, false, write_lock);

  if (!write_lk) {
    return std::unexpected(ToMasterStatus(write_lk.error()));
  }

  auto parse_segment_res = ParsePathToSegment(req.path, false);

  if (!parse_segment_res)
    return std::unexpected(ToMasterStatus(parse_segment_res.error()));

  std::vector<std::string> segments = std::move(parse_segment_res.value());

  auto file_meta_res = namespace_trie_.GetFileMetaCopy(segments);

  if (!file_meta_res)
    return std::unexpected(file_meta_res.error());

  const FileMetadata &file_meta = file_meta_res.value();
  if (req.chunk_index >= file_meta.chunk_handles_.size() ||
      file_meta.chunk_handles_[req.chunk_index] != req.old_handle) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  gfs_master::GetWriteLeaseReply reply;
  {
    std::unique_lock<std::mutex> lk{metadata_mutex_};

    auto old_chunk_it = chunk_map_.find(req.old_handle);
    if (old_chunk_it == chunk_map_.end() ||
        old_chunk_it->second.ref_count_ <= 1) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
    }

    // Resolve primary_endpoint and healthy_endpoints -> alive server_ids.
    std::string primary_id;
    std::vector<std::string> healthy_server_ids;
    std::vector<std::string> healthy_secondary_endpoints;

    for (const auto &[sid, info] : server_map_) {
      if (!info.is_alive_) {
        continue;
      }
      if (info.endpoint_ == req.primary_endpoint) {
        primary_id = sid;
        healthy_server_ids.push_back(sid);
      } else if (std::find(req.healthy_endpoints.begin(),
                           req.healthy_endpoints.end(),
                           info.endpoint_) != req.healthy_endpoints.end()) {
        healthy_server_ids.push_back(sid);
        healthy_secondary_endpoints.push_back(info.endpoint_);
      }
    }

    if (primary_id.empty()) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_NO_CHUNKSERVERS);
    }

    gfs_master::ReplaceChunkOp op;
    op.set_file_path(req.path);
    op.set_chunk_index(req.chunk_index);
    op.set_old_handle(req.old_handle);
    op.set_new_handle(req.new_handle);
    op.set_next_chunk_handle(next_chunk_handle_);

    gfs_master::OpLogEntry entry;
    *(entry.mutable_replace_chunk()) = op;
    if (auto res = oplog_.Append(entry); !res) {
      return std::unexpected(ToMasterStatus(res.error()));
    }

    // Mutate chunk_map_ only after durable oplog write.
    old_chunk_it->second.ref_count_--;

    const auto lease_expiry = now + config_.lease_timeout_;
    chunk_map_[req.new_handle] = ChunkMetadata{
        .chunk_handle_ = req.new_handle,
        .chunk_version_ = req.dst_version,
        .ref_count_ = 1,
        .target_replication_factor_ = file_meta.replication_factor_,
        .is_deleted_ = false,
        .lease_holder_ = primary_id,
        .lease_expiry_ = lease_expiry};

    for (const std::string &sid : healthy_server_ids) {
      AddReplicaLocked(req.new_handle, sid);
    }

    reply.set_status(gfs_master::MasterStatus::MASTER_OK);
    reply.set_chunk_handle(req.new_handle);
    reply.set_chunk_version(req.dst_version);
    reply.set_primary_endpoint(req.primary_endpoint);
    for (const std::string &ep : healthy_secondary_endpoints) {
      reply.add_secondary_endpoint(ep);
    }
    const auto ttl_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            lease_expiry - now)
                            .count();
    reply.set_lease_ttl_ms(ttl_ms);
  } // Releases [4] metadata_mutex_ before acquiring [3] tree_mtx_.

  if (auto replace_res = namespace_trie_.ReplaceChunkHandle(
          segments, req.chunk_index, req.old_handle, req.new_handle);
      !replace_res) {
    return std::unexpected(replace_res.error());
  }

  return reply;
}

} // namespace gfs
