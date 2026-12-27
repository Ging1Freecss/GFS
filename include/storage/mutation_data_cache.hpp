#pragma once

#include "common/gfs_config.hpp"
#include "common/status_mapping.hpp"
#include "storage/error.hpp"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <expected>
#include <iterator>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
namespace gfs {
class MutationDataCache
    : public std::enable_shared_from_this<MutationDataCache> {
public:
  class Entry : public std::enable_shared_from_this<Entry> {
  private:
    static void cleanup(Entry *entry) {
      if (auto ptr = entry->ptr_.lock(); ptr != nullptr) {
        ptr->used_bytes_ -= entry->data_.size();
      }
      delete entry;
    }

    explicit Entry(std::string data_id, std::shared_ptr<MutationDataCache> ptr,
                   std::string &&data)
        : data_id_(std::move(data_id)), ptr_(std::move(ptr)),
          data_(std::move(data)) {}

  public:
    std::string data_id_;
    std::string data_;
    std::chrono::steady_clock::time_point expires_at;
    std::weak_ptr<MutationDataCache> ptr_;

    static auto create(std::string data_id,
                       std::shared_ptr<MutationDataCache> ptr,
                       std::string &&data) -> std::shared_ptr<Entry> {
      auto raw = new Entry{std::move(data_id), std::move(ptr), std::move(data)};

      if (auto it = raw->ptr_.lock(); it != nullptr) {
        it->used_bytes_ += raw->data_.size();
        raw->expires_at = it->cache_ttl_ + std::chrono::steady_clock::now();
      }
      return std::shared_ptr<Entry>{raw, &Entry::cleanup};
    }
  };

private:
  std::list<std::shared_ptr<Entry>> lru_list_;
  using ListIter = std::list<std::shared_ptr<Entry>>::iterator;
  std::unordered_map<std::string, ListIter> index_;

  std::mutex mutex_;
  std::uint64_t max_bytes_;               // max ram allowed to use in buffer
  std::atomic<std::uint64_t> used_bytes_; // current used bytes
  std::chrono::milliseconds cache_ttl_;

  explicit MutationDataCache(const GfsConfig &config)
      : max_bytes_(config.mutation_cache_max_bytes_), used_bytes_(0),
        cache_ttl_(config.mutation_cache_ttl_) {}

  auto erase_node(ListIter list_it) -> ListIter {
    index_.erase((*list_it)->data_id_);
    /*
      returns a brand-new, valid iterator pointing to the element right after
      the one that was deleted (or end() if it was the last element).
    */
    return lru_list_.erase(list_it);
  }

public:
  static auto create(GfsConfig config) -> std::shared_ptr<MutationDataCache> {
    return std::shared_ptr<MutationDataCache>{new MutationDataCache{config}};
  }

  auto put(std::string data_id, std::string payload)
      -> std::expected<void, StorageError>;

  auto get(std::string data_id)
      -> std::expected<std::shared_ptr<const Entry>, StorageError>;

  auto erase(std::string data_id) -> bool;

  [[nodiscard]] auto used_bytes() const noexcept -> std::uint64_t {
    return used_bytes_.load();
  }

  [[nodiscard]] auto size() -> std::size_t {
    std::lock_guard<std::mutex> lk{mutex_};
    return index_.size();
  }
};

inline auto MutationDataCache::get(std::string data_id)
    -> std::expected<std::shared_ptr<const Entry>, StorageError> {
  std::lock_guard<std::mutex> lk{mutex_};

  auto it = index_.find(data_id);

  if (it == index_.end()) {
    return std::unexpected<StorageError>{StorageError::BufferExpired};
  }

  auto curr_time = std::chrono::steady_clock::now();
  auto expires_at = (*it->second)->expires_at;

  if (curr_time >= expires_at) {
    erase_node(it->second);
    return std::unexpected<StorageError>{StorageError::BufferExpired};
  }

  lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
  (*it->second)->expires_at = curr_time + cache_ttl_;

  return *(it->second);
}

inline auto MutationDataCache::erase(std::string data_id) -> bool {
  std::lock_guard<std::mutex> lk{mutex_};

  auto it = index_.find(data_id);
  if (it == index_.end()) {
    return false;
  }

  erase_node(it->second);
  return true;
}

inline auto MutationDataCache::put(std::string data_id, std::string payload)
    -> std::expected<void, StorageError> {

  if (data_id.empty() || payload.empty()) {
    return std::unexpected<StorageError>{StorageError::InvalidArgument};
  }

  if (payload.size() > max_bytes_) {
    return std::unexpected<StorageError>{StorageError::PayloadTooLarge};
  }

  std::lock_guard<std::mutex> lk{mutex_};

  if (auto it = index_.find(data_id); it != index_.end()) {
    erase_node(it->second);
  }

  auto now = std::chrono::steady_clock::now();
  for (auto it = lru_list_.begin(); it != lru_list_.end();) {
    if (now >= (*it)->expires_at) {
      it = erase_node(it);
    } else {
      ++it;
    }
  }

  while (!lru_list_.empty() &&
         (used_bytes_.load() + payload.size()) > max_bytes_) {
    erase_node(std::prev(lru_list_.end()));
  }

  if (used_bytes_.load() + payload.size() > max_bytes_) {
    return std::unexpected<StorageError>{StorageError::CacheBusy};
  }

  std::shared_ptr<Entry> entry_ptr =
      Entry::create(data_id, shared_from_this(), std::move(payload));
  lru_list_.push_front(entry_ptr);
  index_.emplace(std::move(data_id), lru_list_.begin());

  return {};
}
} // namespace gfs