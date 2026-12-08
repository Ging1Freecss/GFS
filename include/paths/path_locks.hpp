#pragma once

#include "storage/error.hpp"
#include <algorithm>
#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <tuple>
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

// "/a/b" -> segments: ["a", "b"]
inline auto ParsePathToSegment(std::string_view path, bool allow_internal)
    -> std::expected<std::vector<std::string>, StorageError> {
  // validate path
  auto res = ValidateParsePath(path, allow_internal);

  if (!res)
    return std::unexpected<StorageError>(res.error());

  std::vector<std::string> segments;

  // important , for parser logic to work
  if (path.size() == 1) {
    return segments;
  }
  std::string buffer = "";
  for (std::uint64_t i = 0; i < path.size();) {
    if (i < path.size() - 1 && path[i] == '/' && path[i + 1] == '/') {
      return std::unexpected(StorageError::InvalidArgument);
    }

    if (path[i] == '/') {
      i++;
      while (i < path.size()) {
        if (path[i] == '/') {
          break;
        }

        if (path[i] == '\0') {
          return std::unexpected(StorageError::InvalidArgument);
        }

        buffer.push_back(path[i]);
        i++;
      }

      if (buffer == "." || buffer == "..") {
        return std::unexpected(StorageError::InvalidArgument);
      }

      segments.emplace_back(buffer);
      buffer.clear();
    }
  }

  return segments;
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
  std::string buffer = "/";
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
        buffer.push_back(path[i]);
        i++;
      }

      if (seg == "." || seg == "..") {
        return std::unexpected(StorageError::InvalidArgument);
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

  NamespaceLockGuard(const NamespaceLockGuard &) = delete;
  NamespaceLockGuard &operator=(const NamespaceLockGuard &) = delete;
  NamespaceLockGuard(NamespaceLockGuard &&other) noexcept = default;
  NamespaceLockGuard &operator=(NamespaceLockGuard &&) noexcept;

  ~NamespaceLockGuard();

private:
  explicit NamespaceLockGuard(std::shared_ptr<PathLockManager> manager)
      : manager_(std::move(manager)) {}

  void Release() noexcept;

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
  friend class NamespaceLockGuard;

public:
  enum class op_type { READ, WRITE };
  using path_type = std::tuple<std::uint64_t, std::string, op_type>;

private:
  explicit PathLockManager() {}

  void AcquireInternal(NamespaceLockGuard &Nlk,
                       const std::vector<path_type> &paths);

  // store lock of each path
  std::unordered_map<std::string, std::shared_ptr<std::shared_mutex>>
      path_locks_;

  // lock for path_locks_
  mutable std::mutex lock_table_mutex_;

public:
  static auto create() -> std::shared_ptr<PathLockManager> {
    return std::shared_ptr<PathLockManager>(new PathLockManager{});
  }

  [[nodiscard]] auto TrackedLockCount() const -> std::size_t {
    std::unique_lock<std::mutex> lk{lock_table_mutex_};
    return path_locks_.size();
  }

  [[nodiscard]]
  auto AcquireLock(std::string_view path, bool allow_internal, ReadLockTag)
      -> std::expected<NamespaceLockGuard, StorageError>;

  [[nodiscard]]
  auto AcquireLock(std::string_view path, bool allow_internal, WriteLockTag)
      -> std::expected<NamespaceLockGuard, StorageError>;

  [[nodiscard]]
  auto AcquireLock(std::string_view src, std::string_view dst,
                   bool allow_internal, SnapshotLockTag)
      -> std::expected<NamespaceLockGuard, StorageError>;
};

inline void NamespaceLockGuard::Release() noexcept {
  while (!locks_.empty()) {
    locks_.pop_back();
  }

  mutex_refs_.clear();

  if (auto mgr = manager_.lock(); mgr != nullptr) {
    std::unique_lock<std::mutex> lk{mgr->lock_table_mutex_};

    for (const std::string &path : level_path_) {
      if (auto it = mgr->path_locks_.find(path);
          it != mgr->path_locks_.end() && it->second.use_count() == 1) {
        mgr->path_locks_.erase(it);
      }
    }
  }
  level_path_.clear();
  manager_.reset();
}

inline NamespaceLockGuard::~NamespaceLockGuard() { Release(); }

inline NamespaceLockGuard &
NamespaceLockGuard::operator=(NamespaceLockGuard &&other) noexcept {
  if (this == &other) {
    return *this;
  }
  Release();
  locks_ = std::move(other.locks_);
  level_path_ = std::move(other.level_path_);
  manager_ = std::move(other.manager_);
  mutex_refs_ = std::move(other.mutex_refs_);

  return *this;
}

inline void
PathLockManager::AcquireInternal(NamespaceLockGuard &Nlk,
                                 const std::vector<path_type> &paths) {
  std::unique_lock<std::mutex> lk{lock_table_mutex_};

  for (const auto &path : paths) {
    const std::string &path_str = std::get<1>(path);
    auto it = path_locks_.find(path_str);
    Nlk.level_path_.push_back(path_str);
    if (it == path_locks_.end()) {
      auto mtx = std::make_shared<std::shared_mutex>();
      path_locks_.insert({path_str, mtx});
      Nlk.mutex_refs_.push_back(mtx);
    } else {
      Nlk.mutex_refs_.push_back(it->second);
    }
  }
  lk.unlock();

  for (std::size_t i = 0; i < Nlk.mutex_refs_.size(); i++) {
    const auto &mtx = Nlk.mutex_refs_[i];

    if (std::get<2>(paths[i]) == op_type::READ) {
      Nlk.locks_.push_back(std::shared_lock<std::shared_mutex>{*mtx});
    } else {
      Nlk.locks_.push_back(std::unique_lock<std::shared_mutex>{*mtx});
    }
  }
}

inline auto PathLockManager::AcquireLock(std::string_view path,
                                         bool allow_internal, ReadLockTag)
    -> std::expected<NamespaceLockGuard, StorageError> {
  auto res = ParsePath(path, allow_internal);

  if (!res) {
    return std::unexpected<StorageError>(res.error());
  }

  NamespaceLockGuard read_lk{shared_from_this()};

  std::vector<path_type> paths;
  for (std::size_t i = 0; i < res.value().size(); i++) {
    const auto &ele = res.value()[i];
    paths.push_back(path_type{ele.second, ele.first, op_type::READ});
  }

  AcquireInternal(read_lk, paths);

  return read_lk;
}

inline auto PathLockManager::AcquireLock(std::string_view path,
                                         bool allow_internal, WriteLockTag)
    -> std::expected<NamespaceLockGuard, StorageError> {
  auto res = ParsePath(path, allow_internal);

  if (!res) {
    return std::unexpected<StorageError>(res.error());
  }

  NamespaceLockGuard write_lk{shared_from_this()};

  std::vector<path_type> paths;
  for (std::size_t i = 0; i < res.value().size() - 1; i++) {
    const auto &ele = res.value()[i];
    paths.push_back(path_type{ele.second, ele.first, op_type::READ});
  }
  paths.push_back(path_type{res.value().back().second, res.value().back().first,
                            op_type::WRITE});
  AcquireInternal(write_lk, paths);
  return write_lk;
}

inline auto PathLockManager::AcquireLock(std::string_view src,
                                         std::string_view dst,
                                         bool allow_internal, SnapshotLockTag)
    -> std::expected<NamespaceLockGuard, StorageError> {

  if (dst == src || dst == "/" || src == "/" ||
      (dst.size() > src.size() && dst.starts_with(src) &&
       dst[src.size()] == '/'))
    return std::unexpected<StorageError>{StorageError::InvalidArgument};

  auto res_src = ParsePath(src, allow_internal);
  auto res_dst = ParsePath(dst, allow_internal);

  if (!res_src || !res_dst) {
    return std::unexpected<StorageError>{StorageError::InvalidArgument};
  }

  std::vector<std::pair<std::string, std::uint64_t>> src_paths =
      std::move(res_src.value());

  std::vector<std::pair<std::string, std::uint64_t>> dst_paths =
      std::move(res_dst.value());

  std::map<std::string, std::pair<std::uint64_t, op_type>> paths_map;

  for (std::size_t i = 0; i < src_paths.size() - 1; i++) {
    paths_map.insert(
        {src_paths[i].first, std::pair{src_paths[i].second, op_type::READ}});
  }

  paths_map.insert({src_paths.back().first,
                    std::pair{src_paths.back().second, op_type::WRITE}});

  for (std::size_t i = 0; i < dst_paths.size() - 1; i++) {

    if (auto it = paths_map.find(dst_paths[i].first); it == paths_map.end()) {

      paths_map.insert(
          {dst_paths[i].first, std::pair{dst_paths[i].second, op_type::READ}});
    }
  }
  if (auto it = paths_map.find(dst_paths.back().first); it != paths_map.end()) {
    it->second.second = op_type::WRITE;
  } else {
    paths_map.insert({dst_paths.back().first,
                      std::pair{dst_paths.back().second, op_type::WRITE}});
  }

  std::vector<path_type> paths;
  for (const auto &[path_string, val] : paths_map) {
    paths.emplace_back(val.first, path_string, val.second);
  }

  std::sort(paths.begin(), paths.end(),
            [](const path_type &a, const path_type &b) -> bool {
              if (std::get<0>(a) == std::get<0>(b)) {
                return std::get<1>(a) < std::get<1>(b);
              }
              return std::get<0>(a) < std::get<0>(b);
            });

  NamespaceLockGuard write_lk{shared_from_this()};
  AcquireInternal(write_lk, paths);

  return write_lk;
}

} // namespace gfs