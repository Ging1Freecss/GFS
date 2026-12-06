#pragma once

#include "storage/error.hpp"
#include <cstdint>
#include <expected>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>
namespace gfs {
// token like boost asio, for different op
struct ReadLockTag {};
struct WriteLockTag {};
struct SnapshotLockTag {};

inline constexpr ReadLockTag read_lock{};
inline constexpr WriteLockTag write_lock{};
inline constexpr SnapshotLockTag snapshot_lock{};

inline auto ValidateParsePath(std::string_view path, bool allow_internal)
    -> std::expected<void, StorageError> {
  // validate path
  if (path.empty() || path[0] != '/') {
    return std::unexpected(StorageError::InvalidArgument);
  }

  if (path.size() > 1 && path.back() == '/') {
    return std::unexpected(StorageError::InvalidArgument);
  }

  if ((!allow_internal) &&
      (path == "/.hidden" || path.starts_with("/.hidden/"))) {
    return std::unexpected(StorageError::InvalidArgument);
  }

  return {};
}

// ParsePath("/a/b/c") gives prefixes = [{"/",0},{ "/a",1}, {"/a/b",2},
// {"/a/b/c",3}]
inline auto ParsePath(std::string_view path, bool allow_internal)
    -> std::expected<std::vector<std::pair<std::string, std::uint64_t>>,
                     StorageError> {

  // validate path
  auto res = ValidateParsePath(path, allow_internal);

  if (!res)
    return std::unexpected<StorageError>(res.error());

  std::vector<std::pair<std::string, std::uint64_t>> prefixes;
  prefixes.emplace_back("/", 0);
  // important , for parser logic to work
  if (path.size() == 1) {
    return prefixes;
  }

  for (std::uint64_t i = 0; i < path.size();) {
    if (i < path.size() - 1 && path[i] == '/' && path[i + 1] == '/') {
      return std::unexpected(StorageError::InvalidArgument);
    }

    if (path[i] == '/') {
      i++;
      std::string seg{""};
      while (i < path.size()) {
        if (path[i] == '/') {
          break;
        }

        if (path[i] == '\0') {
          return std::unexpected(StorageError::InvalidArgument);
        }

        seg.push_back(path[i]);
        i++;
      }

      if (seg == "." || seg == "..") {
        return std::unexpected(StorageError::InvalidArgument);
      }
    }
  }
  std::string buffer = "/";
  for (std::uint64_t i = 0; i < path.size();) {
    if (path[i] == '/') {
      i++;

      while (i < path.size()) {
        if (path[i] == '/') {
          break;
        }

        buffer.push_back(path[i]);
        i++;
      }

      std::uint64_t depth = prefixes.size();
      prefixes.emplace_back(buffer, depth);

      buffer.push_back('/');
    }
  }

  return prefixes;
}

class PathLockManager;

class NamespaceLockGuard {
public:
  friend class PathLockManager;

  NamespaceLockGuard(std::string_view path, bool allow_internal) {
    auto res = ParsePath(path, allow_internal);
  }
  std::weak_ptr<PathLockManager> manager_;

  std::vector<std::string> level_path_; // store path to file

  // this is used to increase ref count in PathLockManager::path_locks_
  // so lk held by locks_ is not destroyed
  std::vector<std::shared_ptr<std::shared_mutex>> mutex_refs_;
  std::vector<std::variant<std::shared_lock<std::shared_mutex>,
                           std::unique_lock<std::shared_mutex>>>
      locks_;
};

class PathLockManager : public std::enable_shared_from_this<PathLockManager> {
public:
  // store lock of each path
  std::unordered_map<std::string, std::shared_ptr<std::shared_mutex>>
      path_locks_;

  // lock for path_locks_
  std::mutex lock_table_mutex_;

  auto Acquire(std::string_view path, bool allow_internal, ReadLockTag)
      -> std::expected<NamespaceLockGuard, StorageError>;

  auto Acquire(std::string_view path, bool allow_internal, WriteLockTag)
      -> std::expected<NamespaceLockGuard, StorageError>;

  auto Acquire(std::string_view path, bool allow_internal, SnapshotLockTag)
      -> std::expected<NamespaceLockGuard, StorageError>;
};

} // namespace gfs