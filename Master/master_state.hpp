#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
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
struct NamespaceNode {
  bool is_directory_{false};
  FileMetadata file_meta_;
};
class MasterState {
private:
  std::unordered_map<std::string, NamespaceNode> namespace_table_;
  std::unordered_map<std::string, std::shared_ptr<std::shared_mutex>>
      path_locks_;
};
} // namespace gfs