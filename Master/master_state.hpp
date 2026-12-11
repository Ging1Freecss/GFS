#pragma once

#include "common/gfs_config.hpp"
#include "gfs_master.pb.h"
#include "paths/path_locks.hpp"
#include "storage/namespace_trie.hpp"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <deque>
#include <expected>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace gfs {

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

  mutable std::mutex metadata_mutex_;
  std::unordered_map<std::uint64_t, ChunkMetadata> chunk_map_;
  std::unordered_map<std::string, ChunkserverInfo> server_map_;
  std::uint64_t next_chunk_handle_{1};

  static constexpr std::size_t kCreationCap = 10;
  static constexpr auto kCreationWindow = std::chrono::seconds{60};

public:
  explicit MasterState(GfsConfig config = GfsConfig{})
      : config_(std::move(config)),
        path_lock_manager_(PathLockManager::create()) {}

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

} // namespace gfs