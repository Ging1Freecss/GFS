#pragma once

#include "gfs_master.pb.h"
#include "paths/path_locks.hpp"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <expected>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace gfs {

struct FileMetadata {
  std::uint64_t replication_factor_;
  std::vector<std::uint64_t> chunk_handles_;
  bool is_deleted_ = false;
  std::chrono::system_clock::time_point deleted_at_;
};

struct TrieNode {
  std::string segment_;
  bool is_directory_{false};

  // populated when is_directory_ = false
  std::optional<FileMetadata> file_meta_;
  // populated when is_directory_ = true
  std::unordered_map<std::string, std::unique_ptr<TrieNode>> children_;
  // populated when moved to /.hidden (covers both files and directories)
  std::chrono::system_clock::time_point hidden_deleted_at_{};
};

struct CheckpointTrieNodeRecord {
  std::string segment_;
  bool is_directory_{false};
  std::optional<FileMetadata> file_meta_;
  std::uint32_t child_count_{0};
  // populated when moved to /.hidden (covers both files and directories)
  std::chrono::system_clock::time_point hidden_deleted_at_{};
};

struct DerivedChunkInfo {
  std::uint64_t target_replication_factor{0};
  bool has_live_ref{false};
};

class NamespaceTrie {
private:
  std::unique_ptr<TrieNode> root_;
  mutable std::shared_mutex tree_mtx_;

  // Walks segments[0..limit-1] (requiring 0..limit-2 to be dirs); returns
  // final node.
  auto WalkToNode(const std::vector<std::string> &segments,
                  std::uint64_t limit) const
      -> std::expected<TrieNode *, gfs_master::MasterStatus>;

  // Deep-copies src subtree and collects every file's chunk_handles into
  // collected_chunks.
  auto CloneRecursive(const TrieNode *src,
                      std::vector<std::uint64_t> &collected_chunks) const
      -> std::unique_ptr<TrieNode>;

  // Recursively gathers all chunk_handles under node (used when permanently
  // deleting).
  void CollectChunkHandlesRecursive(const TrieNode *node,
                                    std::vector<std::uint64_t> &out) const;

  void CollectChunkDerivedInfoRecursive(
      const TrieNode *node, bool in_hidden,
      std::unordered_map<std::uint64_t, DerivedChunkInfo> &out) const;

  // Recursively serializes node and its children in pre-order DFS for
  // checkpointing.
  void ExportDfsRecursive(const TrieNode *node,
                          std::vector<CheckpointTrieNodeRecord> &out) const;

  // Recursively reconstructs a TrieNode subtree from pre-order DFS checkpoint
  // records.
  auto RebuildDfsRecursive(const std::vector<CheckpointTrieNodeRecord> &records,
                           std::size_t &idx)
      -> std::expected<std::unique_ptr<TrieNode>, gfs_master::MasterStatus>;

public:
  // Initializes root "/" and reserved "/.hidden" directories.
  NamespaceTrie() {
    root_ = std::make_unique<TrieNode>();
    root_->is_directory_ = true;
    root_->segment_ = "/";

    auto hidden_node = std::make_unique<TrieNode>();
    hidden_node->is_directory_ = true;
    std::string hidden_path = ".hidden";
    hidden_node->segment_ = hidden_path;

    root_->children_.insert({hidden_path, std::move(hidden_node)});
  }

  /// Attaches a new file/dir/subtree node under an existing directory at
  /// parent_segments.
  auto InsertNode(const std::vector<std::string> &parent_segments,
                  std::unique_ptr<TrieNode> node)
      -> std::expected<void, gfs_master::MasterStatus>;

  /// Ensures every directory along dir_segments exists (mkdir -p); fails if any
  /// is a file.
  auto CreateDirectories(const std::vector<std::string> &dir_segments)
      -> std::expected<void, gfs_master::MasterStatus>;

  /// Checks parent dir exists and target leaf does not exist yet (pre-OpLog
  /// check).
  auto ValidateCreateTarget(const std::vector<std::string> &segments) const
      -> std::expected<void, gfs_master::MasterStatus>;

  auto ValidateMkdirTarget(const std::vector<std::string> &segments) const
      -> std::expected<void, gfs_master::MasterStatus>;
  /// Returns a thread-safe by-value copy of FileMetadata for a file path.
  auto GetFileMetaCopy(const std::vector<std::string> &segments) const
      -> std::expected<FileMetadata, gfs_master::MasterStatus>;

  /// Appends a newly allocated chunk_handle to an existing file's
  /// chunk_handles_.
  auto AppendChunkHandle(const std::vector<std::string> &segments,
                         std::uint64_t chunk_handle)
      -> std::expected<void, gfs_master::MasterStatus>;

  /// Unlinks and returns a non-directory child node from parent_segments.
  auto DetachNode(const std::vector<std::string> &parent_segments,
                  std::string segment)
      -> std::expected<std::unique_ptr<TrieNode>, gfs_master::MasterStatus>;

  /// Soft-deletes a node by moving it into "/.hidden/<hidden_name>" with
  /// deleted_at.
  auto MoveTohidden(const std::vector<std::string> &segments,
                    std::string hidden_name,
                    std::chrono::system_clock::time_point deleted_at)
      -> std::expected<void, gfs_master::MasterStatus>;

  /// Clones the subtree at src_segments and returns {cloned_root,
  /// collected_chunk_handles}.
  auto CloneSubtree(const std::vector<std::string> &src_segments) const
      -> std::expected<
          std::tuple<std::unique_ptr<TrieNode>, std::vector<std::uint64_t>>,
          gfs_master::MasterStatus>;

  /// Returns names of entries in "/.hidden" deleted at or before cutoff (for
  /// GC).
  auto CollectExpiredHidden(std::chrono::system_clock::time_point cutoff) const
      -> std::vector<std::string>;

  /// Permanently removes hidden_name from "/.hidden" and returns all
  /// chunk_handles inside it.
  auto EraseHidden(const std::string &hidden_name)
      -> std::expected<std::vector<std::uint64_t>, gfs_master::MasterStatus>;

  auto CollectAllChunksFromPath(std::string_view path) const
      -> std::expected<std::vector<std::uint64_t>, gfs_master::MasterStatus>;

  /// Exports the entire Trie as pre-order DFS records for atomic checkpointing.
  auto ExportDfs() const -> std::vector<CheckpointTrieNodeRecord>;

  /// Replaces the Trie by rebuilding it from pre-order DFS checkpoint records.
  auto RebuildFromDfs(const std::vector<CheckpointTrieNodeRecord> &records)
      -> std::expected<void, gfs_master::MasterStatus>;

  auto ReplaceChunkHandle(const std::vector<std::string> &segments,
                          std::uint64_t chunk_index,
                          std::uint64_t expected_old_handle,
                          std::uint64_t new_handle)
      -> std::expected<void, gfs_master::MasterStatus>;
  //
  using OpLogFunc = std::function<std::expected<void, gfs_master::MasterStatus>(
      const std::vector<CheckpointTrieNodeRecord> &)>;
  auto ExportDfsAndRun(const OpLogFunc &fn) const
      -> std::expected<void, gfs_master::MasterStatus>;

  auto Exist(const std::vector<std::string> &segments)
      -> std::expected<void, gfs_master::MasterStatus>;

  /// Walks the entire trie once (under shared lock) and computes each chunk's
  /// max target replication factor and whether any live (non-/.hidden) file
  /// references it.
  auto CollectChunkDerivedInfo() const
      -> std::unordered_map<std::uint64_t, DerivedChunkInfo>;
};

// segments element with index 0 to limit-2 has to
// directory and element with index limi-1 is simply return
inline auto NamespaceTrie::WalkToNode(const std::vector<std::string> &segments,
                                      std::uint64_t limit) const
    -> std::expected<TrieNode *, gfs_master::MasterStatus> {
  if (!root_ || limit > segments.size()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  TrieNode *curr = root_.get();

  if (!curr->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  for (std::uint64_t i{0}; i < limit; i++) {
    if (!curr->is_directory_) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    }

    if (auto it = curr->children_.find(segments[i]);
        it != curr->children_.end()) {
      curr = it->second.get();
    } else {
      return std::unexpected(gfs_master::MasterStatus::MASTER_NOT_FOUND);
    }
  }

  return curr;
}

inline auto NamespaceTrie::CloneRecursive(
    const TrieNode *src, std::vector<std::uint64_t> &collected_chunks) const
    -> std::unique_ptr<TrieNode> {
  auto dst = std::make_unique<TrieNode>();
  dst->segment_ = src->segment_;
  dst->is_directory_ = src->is_directory_;

  if (!src->is_directory_) {
    dst->file_meta_ = src->file_meta_;
    if (src->file_meta_.has_value()) {
      for (auto &e : src->file_meta_->chunk_handles_) {
        collected_chunks.push_back(e);
      }
    }
    return dst;
  }

  for (auto &[child_name, child_ptr] : src->children_) {
    dst->children_.insert(
        {child_name, CloneRecursive(child_ptr.get(), collected_chunks)});
  }

  return dst;
}

// insert node into trie DS (parent_segments must already exist as a directory)
inline auto
NamespaceTrie::InsertNode(const std::vector<std::string> &parent_segments,
                          std::unique_ptr<TrieNode> node)
    -> std::expected<void, gfs_master::MasterStatus> {
  if (!node) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  auto res = WalkToNode(parent_segments, parent_segments.size());
  if (!res) {
    return std::unexpected(res.error());
  }

  TrieNode *parent = res.value();
  if (!parent->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  if (parent->children_.contains(node->segment_)) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_ALREADY_EXISTS);
  }

  std::string key = node->segment_;
  parent->children_.emplace(std::move(key), std::move(node));

  return {};
}

inline auto
NamespaceTrie::CreateDirectories(const std::vector<std::string> &dir_segments)
    -> std::expected<void, gfs_master::MasterStatus> {
  if (dir_segments.empty()) {
    return {};
  }

  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  TrieNode *curr = root_.get();
  if (!curr || !curr->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  std::size_t idx = 0;
  while (idx < dir_segments.size()) {
    if (!curr->is_directory_) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    }

    auto it = curr->children_.find(dir_segments[idx]);
    if (it == curr->children_.end()) {
      break;
    }

    curr = it->second.get();
    ++idx;
  }

  // Validate final existing node if all segments already existed
  if (idx == dir_segments.size()) {
    if (!curr->is_directory_) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    }
    return {};
  }

  if (!curr->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  for (; idx < dir_segments.size(); ++idx) {
    auto dir_node = std::make_unique<TrieNode>();
    dir_node->segment_ = dir_segments[idx];
    dir_node->is_directory_ = true;

    TrieNode *next = dir_node.get();
    curr->children_.emplace(dir_segments[idx], std::move(dir_node));
    curr = next;
  }

  return {};
}

/*
    check if a target valid
When creating a new file "/a/b/c", "c" , /a/b/ need to exist
*/
inline auto NamespaceTrie::ValidateCreateTarget(
    const std::vector<std::string> &segments) const
    -> std::expected<void, gfs_master::MasterStatus> {
  if (segments.empty()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_ALREADY_EXISTS);
  }

  std::shared_lock<std::shared_mutex> lk{tree_mtx_};

  auto res = WalkToNode(segments, segments.size() - 1);

  if (!res)
    return std::unexpected(res.error());

  auto parent = res.value();
  if (!parent->is_directory_)
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);

  if (parent->children_.contains(segments.back()))
    return std::unexpected(gfs_master::MasterStatus::MASTER_ALREADY_EXISTS);

  return {};
}

inline auto NamespaceTrie::ValidateMkdirTarget(
    const std::vector<std::string> &segments) const
    -> std::expected<void, gfs_master::MasterStatus> {
  if (segments.empty()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_ALREADY_EXISTS);
  }

  std::shared_lock<std::shared_mutex> lk{tree_mtx_};

  auto res = WalkToNode(segments, segments.size());

  if (res.error() == gfs_master::MasterStatus::MASTER_NOT_FOUND) {
    return {};
  }
  if (!res)
    return std::unexpected(res.error());

  auto node = res.value();
  if (!node->is_directory_)
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);

  return {};
}

// get metadata of file
inline auto
NamespaceTrie::GetFileMetaCopy(const std::vector<std::string> &segments) const
    -> std::expected<FileMetadata, gfs_master::MasterStatus> {
  std::shared_lock<std::shared_mutex> lk{tree_mtx_};

  auto res = WalkToNode(segments, segments.size());

  if (!res)
    return std::unexpected(res.error());

  if (res.value()->is_directory_ || !res.value()->file_meta_.has_value())
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);

  TrieNode *node = res.value();

  return node->file_meta_.value();
}

// append chunk handle to file node
inline auto
NamespaceTrie::AppendChunkHandle(const std::vector<std::string> &segments,
                                 std::uint64_t chunk_handle)
    -> std::expected<void, gfs_master::MasterStatus> {
  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  auto res = WalkToNode(segments, segments.size());

  if (!res)
    return std::unexpected(res.error());

  if (res.value()->is_directory_ || !res.value()->file_meta_.has_value())
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);

  TrieNode *node = res.value();
  node->file_meta_->chunk_handles_.push_back(chunk_handle);

  return {};
}

inline auto
NamespaceTrie::DetachNode(const std::vector<std::string> &parent_segments,
                          std::string segment)
    -> std::expected<std::unique_ptr<TrieNode>, gfs_master::MasterStatus> {
  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  auto res = WalkToNode(parent_segments, parent_segments.size());
  if (!res)
    return std::unexpected(res.error());

  TrieNode *parent = res.value();
  if (!parent->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  if (auto it = parent->children_.find(segment);
      it != parent->children_.end()) {

    if (it->second->is_directory_) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    }

    std::unique_ptr<TrieNode> node{std::move(it->second)};
    parent->children_.erase(it);
    return node;
  }

  return std::unexpected(gfs_master::MasterStatus::MASTER_NOT_FOUND);
}

// segments here need to be the entire length from top to file
inline auto
NamespaceTrie::MoveTohidden(const std::vector<std::string> &segments,
                            std::string hidden_name,
                            std::chrono::system_clock::time_point deleted_at)
    -> std::expected<void, gfs_master::MasterStatus> {
  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  if (segments.empty())
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);

  auto res = WalkToNode(segments, segments.size() - 1);

  if (!res)
    return std::unexpected(res.error());

  TrieNode *parent_node = res.value();

  if (!parent_node->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }
  auto it_child = parent_node->children_.find(segments.back());

  if (it_child == parent_node->children_.end()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_NOT_FOUND);
  }

  std::unique_ptr<TrieNode> child_node{std::move(it_child->second)};
  parent_node->children_.erase(it_child);

  child_node->hidden_deleted_at_ = deleted_at;
  if (child_node->file_meta_) {
    child_node->file_meta_->is_deleted_ = true;
    child_node->file_meta_->deleted_at_ = deleted_at;
  }
  child_node->segment_ = std::move(hidden_name);

  if (auto it = root_->children_.find(".hidden");
      it != root_->children_.end()) {
    std::string key = child_node->segment_;
    auto [ins_it, inserted] =
        it->second->children_.emplace(std::move(key), std::move(child_node));
    if (!inserted) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
    }
    return {};
  }

  return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
}

inline auto
NamespaceTrie::CloneSubtree(const std::vector<std::string> &src_segments) const
    -> std::expected<
        std::tuple<std::unique_ptr<TrieNode>, std::vector<std::uint64_t>>,
        gfs_master::MasterStatus> {
  if (src_segments.empty())
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);

  std::shared_lock<std::shared_mutex> lk{tree_mtx_};
  auto res = WalkToNode(src_segments, src_segments.size());

  if (!res)
    return std::unexpected(res.error());

  std::vector<std::uint64_t> collected_chunks;
  auto dst = CloneRecursive(res.value(), collected_chunks);

  return std::tuple{std::move(dst), std::move(collected_chunks)};
}

inline void NamespaceTrie::CollectChunkHandlesRecursive(
    const TrieNode *node, std::vector<std::uint64_t> &out) const {
  if (!node) {
    return;
  }
  if (!node->is_directory_) {
    if (node->file_meta_.has_value()) {
      out.insert(out.end(), node->file_meta_->chunk_handles_.begin(),
                 node->file_meta_->chunk_handles_.end());
    }
    return;
  }
  for (const auto &[_, child] : node->children_) {
    CollectChunkHandlesRecursive(child.get(), out);
  }
}

inline auto NamespaceTrie::CollectExpiredHidden(
    std::chrono::system_clock::time_point cutoff) const
    -> std::vector<std::string> {
  std::shared_lock<std::shared_mutex> lk{tree_mtx_};
  std::vector<std::string> expired;

  auto it_hidden = root_->children_.find(".hidden");
  if (it_hidden == root_->children_.end() ||
      !it_hidden->second->is_directory_) {
    return expired;
  }

  for (const auto &[name, node] : it_hidden->second->children_) {
    const auto deleted_at = node->file_meta_.has_value()
                                ? node->file_meta_->deleted_at_
                                : node->hidden_deleted_at_;
    if (deleted_at <= cutoff) {
      expired.push_back(name);
    }
  }
  return expired;
}

inline auto NamespaceTrie::EraseHidden(const std::string &hidden_name)
    -> std::expected<std::vector<std::uint64_t>, gfs_master::MasterStatus> {
  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  auto it_hidden = root_->children_.find(".hidden");
  if (it_hidden == root_->children_.end() ||
      !it_hidden->second->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
  }

  auto it = it_hidden->second->children_.find(hidden_name);
  if (it == it_hidden->second->children_.end()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_NOT_FOUND);
  }

  std::vector<std::uint64_t> chunks;
  CollectChunkHandlesRecursive(it->second.get(), chunks);
  it_hidden->second->children_.erase(it);
  return chunks;
}

inline auto NamespaceTrie::CollectAllChunksFromPath(std::string_view path) const
    -> std::expected<std::vector<std::uint64_t>, gfs_master::MasterStatus> {
  auto seg_res = ParsePathToSegment(path, false);
  if (!seg_res || seg_res->empty()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }
  const auto &segments = *seg_res;

  std::shared_lock<std::shared_mutex> lk{tree_mtx_};
  auto node_res = WalkToNode(segments, segments.size());
  if (!node_res) {
    return std::unexpected(node_res.error());
  }

  std::vector<std::uint64_t> chunks;
  CollectChunkHandlesRecursive(node_res.value(), chunks);

  // Deduplicate in case two files inside the subtree share a snapshot chunk.
  std::sort(chunks.begin(), chunks.end());
  chunks.erase(std::unique(chunks.begin(), chunks.end()), chunks.end());
  return chunks;
}

inline void NamespaceTrie::ExportDfsRecursive(
    const TrieNode *node, std::vector<CheckpointTrieNodeRecord> &out) const {
  CheckpointTrieNodeRecord rec;
  rec.segment_ = node->segment_;
  rec.is_directory_ = node->is_directory_;
  rec.file_meta_ = node->file_meta_;
  rec.child_count_ = static_cast<std::uint32_t>(node->children_.size());
  rec.hidden_deleted_at_ = node->hidden_deleted_at_;
  out.push_back(std::move(rec));

  for (const auto &[_, child] : node->children_) {
    ExportDfsRecursive(child.get(), out);
  }
}

inline auto NamespaceTrie::ExportDfs() const
    -> std::vector<CheckpointTrieNodeRecord> {
  std::shared_lock<std::shared_mutex> lk{tree_mtx_};
  std::vector<CheckpointTrieNodeRecord> out;
  if (root_) {
    ExportDfsRecursive(root_.get(), out);
  }
  return out;
}

inline auto NamespaceTrie::RebuildDfsRecursive(
    const std::vector<CheckpointTrieNodeRecord> &records, std::size_t &idx)
    -> std::expected<std::unique_ptr<TrieNode>, gfs_master::MasterStatus> {
  if (idx >= records.size()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
  }

  const auto &rec = records[idx++];
  auto node = std::make_unique<TrieNode>();
  node->segment_ = rec.segment_;
  node->is_directory_ = rec.is_directory_;
  node->file_meta_ = rec.file_meta_;
  node->hidden_deleted_at_ = rec.hidden_deleted_at_;
  if (node->file_meta_.has_value()) {
    node->hidden_deleted_at_ = node->file_meta_->deleted_at_;
  }

  for (std::uint32_t c = 0; c < rec.child_count_; ++c) {
    auto child_res = RebuildDfsRecursive(records, idx);
    if (!child_res) {
      return std::unexpected(child_res.error());
    }
    std::string key = child_res.value()->segment_;
    node->children_.emplace(std::move(key), std::move(child_res.value()));
  }

  return node;
}

inline auto NamespaceTrie::RebuildFromDfs(
    const std::vector<CheckpointTrieNodeRecord> &records)
    -> std::expected<void, gfs_master::MasterStatus> {
  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  if (records.empty()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
  }

  std::size_t idx = 0;
  auto rebuilt_root = RebuildDfsRecursive(records, idx);
  if (!rebuilt_root || idx != records.size()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
  }

  if (!rebuilt_root.value()->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
  }

  if (!rebuilt_root.value()->children_.contains(".hidden")) {
    auto hidden_node = std::make_unique<TrieNode>();
    hidden_node->is_directory_ = true;
    hidden_node->segment_ = ".hidden";
    rebuilt_root.value()->children_.emplace(".hidden", std::move(hidden_node));
  }

  root_ = std::move(rebuilt_root.value());
  return {};
}

inline auto NamespaceTrie::ExportDfsAndRun(const OpLogFunc &fn) const
    -> std::expected<void, gfs_master::MasterStatus> {
  std::shared_lock<std::shared_mutex> tree_lk{tree_mtx_};
  return fn(ExportDfs());
}

inline auto NamespaceTrie::Exist(const std::vector<std::string> &segments)
    -> std::expected<void, gfs_master::MasterStatus> {
  std::shared_lock<std::shared_mutex> lk{tree_mtx_};

  if (auto res = WalkToNode(segments, segments.size()); !res) {
    return std::unexpected(res.error());
  }

  return {};
}

inline void NamespaceTrie::CollectChunkDerivedInfoRecursive(
    const TrieNode *node, bool in_hidden,
    std::unordered_map<std::uint64_t, DerivedChunkInfo> &out) const {
  if (!node) {
    return;
  }

  if (!node->is_directory_) {
    if (node->file_meta_.has_value()) {
      const FileMetadata &fm = node->file_meta_.value();
      const bool is_live = (!in_hidden && !fm.is_deleted_);
      for (std::uint64_t handle : fm.chunk_handles_) {
        auto &info = out[handle];
        if (fm.replication_factor_ > info.target_replication_factor) {
          info.target_replication_factor = fm.replication_factor_;
        }
        if (is_live) {
          info.has_live_ref = true;
        }
      }
    }
    return;
  }

  const bool is_root = (node == root_.get());
  for (const auto &[child_name, child_ptr] : node->children_) {
    const bool child_in_hidden =
        in_hidden || (is_root && child_name == ".hidden");
    CollectChunkDerivedInfoRecursive(child_ptr.get(), child_in_hidden, out);
  }
}

inline auto NamespaceTrie::CollectChunkDerivedInfo() const
    -> std::unordered_map<std::uint64_t, DerivedChunkInfo> {
  std::shared_lock<std::shared_mutex> lk{tree_mtx_};
  std::unordered_map<std::uint64_t, DerivedChunkInfo> out;
  if (root_) {
    CollectChunkDerivedInfoRecursive(root_.get(), false, out);
  }
  return out;
}

inline auto NamespaceTrie::ReplaceChunkHandle(
    const std::vector<std::string> &segments, std::uint64_t chunk_index,
    std::uint64_t expected_old_handle, std::uint64_t new_handle)
    -> std::expected<void, gfs_master::MasterStatus> {
  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  std::expected<TrieNode *, gfs_master::MasterStatus> node_res =
      WalkToNode(segments, segments.size());

  if (!node_res) {
    return std::unexpected(node_res.error());
  }

  TrieNode *node = node_res.value();

  if (node->is_directory_ || !node->file_meta_.has_value()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  if (chunk_index < node->file_meta_->chunk_handles_.size() &&
      node->file_meta_->chunk_handles_[chunk_index] == expected_old_handle) {
    node->file_meta_->chunk_handles_[chunk_index] = new_handle;
    return {};
  }

  return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
}
} // namespace gfs