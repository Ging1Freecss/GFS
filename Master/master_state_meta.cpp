#include "master_state.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <expected>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace gfs {

void MasterState::AddReplicaLocked(std::uint64_t chunk_handle,
                                   std::string server_id) {
  auto chunk_it = chunk_map_.find(chunk_handle);
  auto server_it = server_map_.find(server_id);
  if (chunk_it == chunk_map_.end() || server_it == server_map_.end()) {
    return;
  }

  chunk_it->second.replicas_.insert(server_id);
  server_it->second.hosted_chunks_.insert(chunk_handle);
}

void MasterState::RemoveReplicaLocked(std::uint64_t chunk_handle,
                                      std::string server_id) {

  if (auto it = chunk_map_.find(chunk_handle); it != chunk_map_.end()) {
    it->second.replicas_.erase(server_id);
  }

  if (auto it = server_map_.find(server_id); it != server_map_.end()) {
    it->second.hosted_chunks_.erase(chunk_handle);
  }
}

void MasterState::RemoveReplicaByEndpoint(std::uint64_t chunk_handle,
                                          std::string_view endpoint) {
  std::unique_lock<std::mutex> lk{metadata_mutex_};
  for (const auto &[server_id, info] : server_map_) {
    if (info.endpoint_ == endpoint) {
      RemoveReplicaLocked(chunk_handle, server_id);
      return;
    }
  }
}

auto MasterState::SelectReplicasForNewChunkLocked(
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

void MasterState::ReapDeadChunkservers(
    std::chrono::steady_clock::time_point now) {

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
      info.pending_clones_.clear();
      info.active_clones_ = 0;

      // Immediately release any in-flight clone slots assigned to the dead
      // target so those chunks can be re-scheduled on the next watchdog tick.
      for (auto cf = in_flight_clones_.begin();
           cf != in_flight_clones_.end();) {
        if (cf->second.target_server_id == info.server_id_) {
          cf = in_flight_clones_.erase(cf);
        } else {
          ++cf;
        }
      }
    }
  }
}

void MasterState::ScheduleReReplication(
    std::chrono::steady_clock::time_point now) {
  std::unique_lock<std::mutex> lk{metadata_mutex_};

  // 1. Reclaim timed-out clone assignments.
  // because of this we may exceed replication factor
  // if chunkserver is slow
  for (auto it = in_flight_clones_.begin(); it != in_flight_clones_.end();) {
    if (now - it->second.started_at > kCloneTimeout) {
      if (auto s_it = server_map_.find(it->second.target_server_id);
          s_it != server_map_.end() && s_it->second.active_clones_ > 0) {
        s_it->second.active_clones_--;
      }
      it = in_flight_clones_.erase(it);
    } else {
      ++it;
    }
  }

  if (in_flight_clones_.size() >= kMaxClusterClones) {
    return;
  }

  // 2. Collect under-replicated, quiescent (no active lease) chunks.
  struct Candidate {
    std::uint64_t handle{0};
    std::uint64_t version{0};
    std::uint64_t missing{0};
    bool is_deleted{false};
    std::string source_endpoint;
    std::unordered_set<std::string> existing_racks;
  };

  std::vector<Candidate> candidates;
  for (const auto &[handle, meta] : chunk_map_) {
    if (in_flight_clones_.contains(handle)) {
      continue;
    }
    // Skip chunks with an active write lease to avoid cloning mid-mutation.
    if (!meta.lease_holder_.empty() && now < meta.lease_expiry_) {
      continue;
    }

    std::size_t alive_count = 0;
    std::string source_ep;
    std::unordered_set<std::string> racks;
    for (const std::string &sid : meta.replicas_) {
      if (auto s_it = server_map_.find(sid);
          s_it != server_map_.end() && s_it->second.is_alive_) {
        ++alive_count;
        if (source_ep.empty()) {
          source_ep = s_it->second.endpoint_;
        }
        racks.insert(s_it->second.rack_id_);
      }
    }

    if (alive_count == 0 || alive_count >= meta.target_replication_factor_) {
      continue;
    }

    candidates.push_back(Candidate{
        .handle = handle,
        .version = meta.chunk_version_,
        .missing = meta.target_replication_factor_ - alive_count,
        .is_deleted = meta.is_deleted_,
        .source_endpoint = std::move(source_ep),
        .existing_racks = std::move(racks),
    });
  }

  // 3. Priority: most missing replicas first, live files before deleted files.
  std::sort(candidates.begin(), candidates.end(),
            [](const Candidate &a, const Candidate &b) {
              if (a.missing != b.missing) {
                return a.missing > b.missing;
              }
              return !a.is_deleted && b.is_deleted;
            });

  // 4. Pick targets respecting per-server/cluster clone caps and rack spread.
  for (const Candidate &cand : candidates) {
    if (in_flight_clones_.size() >= kMaxClusterClones) {
      break;
    }

    const ChunkMetadata &meta = chunk_map_.at(cand.handle);
    ChunkserverInfo *best_target = nullptr;
    bool best_distinct_rack = false;

    for (auto &[sid, info] : server_map_) {
      if (!info.is_alive_ || info.active_clones_ >= kMaxServerClones ||
          meta.replicas_.contains(sid)) {
        continue;
      }

      const bool distinct_rack = !cand.existing_racks.contains(info.rack_id_);
      if (!best_target) {
        best_target = &info;
        best_distinct_rack = distinct_rack;
        continue;
      }

      if (distinct_rack != best_distinct_rack) {
        if (distinct_rack) {
          best_target = &info;
          best_distinct_rack = true;
        }
        continue;
      }

      if (info.active_clones_ != best_target->active_clones_) {
        if (info.active_clones_ < best_target->active_clones_) {
          best_target = &info;
        }
      } else if (info.disk_free_bytes_ > best_target->disk_free_bytes_) {
        best_target = &info;
      }
    }

    if (!best_target) {
      continue;
    }

    gfs_master::CloneCommand cmd;
    cmd.set_chunk_handle(cand.handle);
    cmd.set_target_version(cand.version);
    cmd.set_source_endpoint(cand.source_endpoint);

    best_target->pending_clones_.push_back(std::move(cmd));
    best_target->active_clones_++;
    in_flight_clones_.emplace(
        cand.handle, InFlightClone{.target_server_id = best_target->server_id_,
                                   .target_version = cand.version,
                                   .started_at = now});
  }
}

void MasterState::ExpireLeases(std::chrono::steady_clock::time_point now) {
  std::unique_lock<std::mutex> lk{metadata_mutex_};
  for (auto &[key, meta] : chunk_map_) {
    if (!meta.lease_holder_.empty() && now >= meta.lease_expiry_) {
      meta.lease_holder_.clear();
      meta.lease_expiry_ = {};
    }
  }
}

auto MasterState::AliveServerCount() const -> std::size_t {
  std::unique_lock<std::mutex> lk{metadata_mutex_};
  std::size_t count = 0;
  for (const auto &[_, info] : server_map_) {
    if (info.is_alive_) {
      ++count;
    }
  }
  return count;
}

auto MasterState::ClearLeaseIfMatch(std::uint64_t chunk_handle,
                                    std::string_view primary_endpoint,
                                    std::uint64_t version)
    -> std::expected<void, gfs_master::MasterStatus> {
  std::unique_lock<std::mutex> lk{metadata_mutex_};

  auto it = chunk_map_.find(chunk_handle);
  if (it == chunk_map_.end()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_NOT_FOUND);
  }

  if (it->second.chunk_version_ == version &&
      !it->second.lease_holder_.empty()) {
    auto server_it = server_map_.find(it->second.lease_holder_);
    if (server_it != server_map_.end() &&
        server_it->second.endpoint_ == primary_endpoint) {
      it->second.lease_holder_.clear();
      it->second.lease_expiry_ = {};
      return {};
    }
  }

  return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
}

} // namespace gfs
