#pragma once

#include "gfs_master.pb.h"
#include <chrono>
#include <cstdint>
#include <expected>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace gfs {

struct FileMetadata {
  std::uint64_t replication_factor_;
  std::vector<std::uint64_t> chunk_handles_;
  bool is_deleted_ = false;
  std::chrono::steady_clock::time_point deleted_at_;
};

struct TrieNode {
  std::string segment_;
  bool is_directory_;

  // populated when is_directory_ = false
  std::optional<FileMetadata> file_meta_;
  // populated when is_directory_ = true
  std::unordered_map<std::string, std::unique_ptr<TrieNode>> children_;
};

class NamespaceTrie {
private:
  std::unique_ptr<TrieNode> root_;
  mutable std::shared_mutex tree_mtx_;

  auto WalkToNode(const std::vector<std::string> &segments,
                  std::uint64_t limit) const
      -> std::expected<TrieNode *, gfs_master::MasterStatus>;

  auto GetFileNode(const std::vector<std::string> &segments) const
      -> std::expected<TrieNode *, gfs_master::MasterStatus>;

  auto CloneRecursive(const TrieNode *src,
                      std::vector<std::uint64_t> &collected_chunks) const
      -> std::unique_ptr<TrieNode>;

public:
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
  auto InsertNode(const std::vector<std::string> &parent_segments,
                  std::unique_ptr<TrieNode> node)
      -> std::expected<void, gfs_master::MasterStatus>;

  /**
   * @brief Ensures every directory along dir_segments exists (mkdir -p).
   * Fails with MASTER_INVALID_PATH if any existing segment is a file.
   */
  auto CreateDirectories(const std::vector<std::string> &dir_segments)
      -> std::expected<void, gfs_master::MasterStatus>;

  auto ValidateCreateTarget(const std::vector<std::string> &segments) const
      -> std::expected<void, gfs_master::MasterStatus>;

  auto GetFileMetaCopy(const std::vector<std::string> &segments) const
      -> std::expected<FileMetadata, gfs_master::MasterStatus>;

  auto AppendChunkHandle(const std::vector<std::string> &segments,
                         std::uint64_t chunk_handle)
      -> std::expected<void, gfs_master::MasterStatus>;

  auto DetachNode(const std::vector<std::string> &parent_segments,
                  std::string segment)
      -> std::expected<std::unique_ptr<TrieNode>, gfs_master::MasterStatus>;

  auto MoveTohidden(const std::vector<std::string> &segments,
                    std::string hidden_name,
                    std::chrono::steady_clock::time_point deleted_at)
      -> std::expected<void, gfs_master::MasterStatus>;

  auto CloneSubtree(const std::vector<std::string> &src_segments)
      -> std::expected<
          std::tuple<std::unique_ptr<TrieNode>, std::vector<std::uint64_t>>,
          gfs_master::MasterStatus>;
};

// segments element with index 0 to limit-2 has to
// directory and element with index limi-1 is simply return
inline auto NamespaceTrie::WalkToNode(const std::vector<std::string> &segments,
                                      std::uint64_t limit) const
    -> std::expected<TrieNode *, gfs_master::MasterStatus> {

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

// segments.back() has to file to return success
inline auto
NamespaceTrie::GetFileNode(const std::vector<std::string> &segments) const
    -> std::expected<TrieNode *, gfs_master::MasterStatus> {
  auto res = WalkToNode(segments, segments.size() - 1);

  if (!res)
    return std::unexpected(res.error());

  TrieNode *parent = res.value();

  if (auto it = parent->children_.find(segments.back());
      it != parent->children_.end()) {

    if (it->second->is_directory_) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    }
    return it->second.get();
  }

  return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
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

inline auto NamespaceTrie::CreateDirectories(
    const std::vector<std::string> &dir_segments)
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

  if (res.value()->is_directory_)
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

  if (auto it = parent->children_.find(segment);
      it != parent->children_.end()) {

    if (it->second->is_directory_) {
      return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    }

    std::unique_ptr<TrieNode> node{std::move(it->second)};
    parent->children_.erase(it);
    return node;
  }

  return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
}

// segments here need to be the entire length from top to file
inline auto
NamespaceTrie::MoveTohidden(const std::vector<std::string> &segments,
                            std::string hidden_name,
                            std::chrono::steady_clock::time_point deleted_at)
    -> std::expected<void, gfs_master::MasterStatus> {
  std::unique_lock<std::shared_mutex> lk{tree_mtx_};

  if (segments.empty())
    return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);

  auto res = WalkToNode(segments, segments.size() - 1);

  if (!res)
    return std::unexpected(res.error());

  TrieNode *parent_node = res.value();

  if (!parent_node->is_directory_) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }
  auto it_child = parent_node->children_.find(segments.back());

  if (it_child == parent_node->children_.end()) {
    return std::unexpected(gfs_master::MasterStatus::MASTER_INVALID_PATH);
  }

  std::unique_ptr<TrieNode> child_node{std::move(it_child->second)};
  parent_node->children_.erase(it_child);

  if (child_node->file_meta_) {
    child_node->file_meta_->is_deleted_ = true;
    child_node->file_meta_->deleted_at_ = deleted_at;
  }
  child_node->segment_ = hidden_name;

  if (auto it = root_->children_.find(".hidden");
      it != root_->children_.end()) {
    it->second->children_.emplace(child_node->segment_, std::move(child_node));
    return {};
  }

  return std::unexpected(gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
}

inline auto
NamespaceTrie::CloneSubtree(const std::vector<std::string> &src_segments)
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
} // namespace gfs