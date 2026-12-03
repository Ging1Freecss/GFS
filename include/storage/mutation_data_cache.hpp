#pragma once

#include <chrono>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
namespace gfs {
class MutationDataCache
    : public std::enable_shared_from_this<MutationDataCache> {
private:
  struct Entry {
    std::string data_id;
    std::string data;
    std::chrono::steady_clock::time_point expires_at;
    std::weak_ptr<MutationDataCache> ptr_;
  };

  std::unordered_map<std::string, std::list<std::shared_ptr<Entry>>>
      mutation_cache_table_;

  std::mutex mutex_;
  std::uint64_t max_bytes_;
  std::chrono::milliseconds cache_tll_;

  explicit MutationDataCache() {}
};
} // namespace gfs