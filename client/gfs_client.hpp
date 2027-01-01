#pragma once

#include "common/gfs_config.hpp"
#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_chunkserver.pb.h"
#include "gfs_master.grpc.pb.h"
#include "gfs_master.pb.h"

#include <agrpc/grpc_context.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/thread_pool.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <grpcpp/support/status.h>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace gfs {

namespace asio = boost::asio;

struct ChunkCacheKey {
  std::string path;
  std::uint64_t chunk_index{0};

  auto operator==(const ChunkCacheKey &) const -> bool = default;
};

struct ChunkCacheKeyHash {
  auto operator()(const ChunkCacheKey &k) const noexcept -> std::size_t {
    const std::size_t h1 = std::hash<std::string>{}(k.path);
    const std::size_t h2 = std::hash<std::uint64_t>{}(k.chunk_index);
    return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
  }
};

struct LeaseEntry {
  std::uint64_t chunk_handle{0};
  std::uint64_t chunk_version{0};
  std::string primary_endpoint;
  std::vector<std::string> secondary_endpoints;
  std::chrono::steady_clock::time_point local_expiry{};
};

struct ChunkLocationEntry {
  std::uint64_t chunk_handle{0};
  std::uint64_t chunk_version{0};
  std::vector<std::string> replica_endpoints;
  std::chrono::steady_clock::time_point local_expiry{};
};

struct ClientOptions {
  std::uint32_t read_prefetch_count{4};
  std::chrono::milliseconds read_cache_ttl{std::chrono::seconds(30)};
  int max_tier1_retries{3};
  int max_tier2_retries{5};
  std::chrono::milliseconds tier1_backoff{std::chrono::milliseconds(20)};
  std::chrono::milliseconds tier2_backoff{std::chrono::milliseconds(100)};
};

struct ClientError {
  std::string message;
};

struct FramedRecord {
  std::uint64_t writer_id{0};
  std::uint64_t seq{0};
  std::uint64_t file_offset{0};
  std::string payload;
};

class GfsClient {
public:
  explicit GfsClient(std::string master_endpoint,
                     GfsConfig config = GfsConfig{},
                     ClientOptions options = ClientOptions{},
                     std::size_t num_threads = 4, std::string endpoint = {},
                     std::string rack_id = {});
  ~GfsClient();

  GfsClient(const GfsClient &) = delete;
  GfsClient &operator=(const GfsClient &) = delete;

  void stop();

  // Stub & ID helpers
  [[nodiscard]] auto get_or_create_chunkserver_stub(const std::string &endpoint)
      -> gfs_chunkserver::ChunkserverService::Stub *;
  [[nodiscard]] auto make_unique_data_id() -> std::string;

  // Topology-aware daisy-chain ordering (IP-based distance per GFS Sec 3.2)
  [[nodiscard]] auto order_replicas_closest_first(
      const std::string &primary,
      const std::vector<std::string> &secondaries) const
      -> std::vector<std::string>;

  // Lease & Read location caches
  [[nodiscard]] auto get_cached_lease(const std::string &path,
                                      std::uint64_t chunk_index)
      -> std::optional<LeaseEntry>;
  void put_cached_lease(const std::string &path, std::uint64_t chunk_index,
                        const gfs_master::GetWriteLeaseReply &reply);
  void invalidate_lease(const std::string &path, std::uint64_t chunk_index);

  [[nodiscard]] auto get_cached_read_location(const std::string &path,
                                              std::uint64_t chunk_index)
      -> std::optional<ChunkLocationEntry>;
  void put_cached_read_location(const std::string &path,
                                const gfs_master::ChunkLocation &loc);
  void invalidate_read_location(const std::string &path,
                                std::uint64_t chunk_index);

  auto create_file(const std::string &path, std::int64_t replication_factor = 0)
      -> std::expected<void, ClientError>;

  auto create_file_async(const std::string &path,
                         std::int64_t replication_factor = 0)
      -> asio::awaitable<std::expected<void, ClientError>>;

  auto mkdir(const std::string &path) -> std::expected<void, ClientError>;

  auto mkdir_async(const std::string &path)
      -> asio::awaitable<std::expected<void, ClientError>>;

  auto delete_file(const std::string &path) -> std::expected<void, ClientError>;

  auto delete_file_async(const std::string &path)
      -> asio::awaitable<std::expected<void, ClientError>>;

  auto snapshot(const std::string &src_path, const std::string &dst_path)
      -> std::expected<void, ClientError>;

  auto snapshot_async(const std::string &src_path, const std::string &dst_path)
      -> asio::awaitable<std::expected<void, ClientError>>;

  auto write(const std::string &path, std::uint64_t file_offset,
             std::string_view data) -> std::expected<void, ClientError>;

  auto write_async(const std::string &path, std::uint64_t file_offset,
                   std::string_view data)
      -> asio::awaitable<std::expected<void, ClientError>>;

  auto read(const std::string &path, std::uint64_t file_offset,
            std::uint64_t length) -> std::expected<std::string, ClientError>;

  auto read_async(const std::string &path, std::uint64_t file_offset,
                  std::uint64_t length)
      -> asio::awaitable<std::expected<std::string, ClientError>>;

  auto append(const std::string &path, std::string_view record)
      -> std::expected<std::uint64_t, ClientError>;

  auto append_async(const std::string &path, std::string_view record)
      -> asio::awaitable<std::expected<std::uint64_t, ClientError>>;

  // Layer 2 self-identifying record framing:
  // [magic:u32][writer_id:u64][seq:u64][payload_len:u32][payload][crc32c:u32]
  static constexpr std::uint32_t kRecordMagic = 0x52454331u; // "REC1"
  static constexpr std::size_t kRecordHeaderSize = 24u;
  static constexpr std::size_t kRecordFooterSize = 4u;

  [[nodiscard]] static auto encode_record(std::uint64_t writer_id,
                                          std::uint64_t seq,
                                          std::string_view payload)
      -> std::string;

  [[nodiscard]] static auto
  scan_records(std::string_view chunk_data, std::uint64_t base_file_offset,
               std::set<std::pair<std::uint64_t, std::uint64_t>> &seen)
      -> std::vector<FramedRecord>;

  auto append_record(const std::string &path, std::string_view payload)
      -> std::expected<std::uint64_t, ClientError>;

  auto append_record_async(const std::string &path, std::string_view payload)
      -> asio::awaitable<std::expected<std::uint64_t, ClientError>>;

  auto read_records(const std::string &path)
      -> std::expected<std::vector<FramedRecord>, ClientError>;

  auto read_records_async(const std::string &path)
      -> asio::awaitable<std::expected<std::vector<FramedRecord>, ClientError>>;

  auto get_append_chunk_hint(const std::string &path) -> std::uint64_t;
  void update_append_chunk_hint(const std::string &path,
                                std::uint64_t chunk_index);

  auto write_single_chunk(const std::string &path, std::uint64_t chunk_index,
                          std::uint64_t chunk_offset, std::string_view slice)
      -> asio::awaitable<std::expected<void, ClientError>>;

  auto poll_push_data(std::string_view data, std::uint64_t offset,
                      std::string endpoint,
                      std::vector<std::string> forward_chain,
                      std::string data_id)
      -> asio::awaitable<std::expected<gfs_chunkserver::PushAck, grpc::Status>>;

  auto poll_commit_write(gfs_chunkserver::CommitWriteRequest &req,
                         std::string primary_endpoint)
      -> asio::awaitable<
          std::expected<gfs_chunkserver::CommitWriteReply, grpc::Status>>;

  auto poll_commit_record_append(
      gfs_chunkserver::CommitRecordAppendRequest &req,
      std::string primary_endpoint)
      -> asio::awaitable<std::expected<gfs_chunkserver::CommitRecordAppendReply,
                                       grpc::Status>>;

  auto poll_get_write_lease(gfs_master::GetWriteLeaseRequest &request)
      -> asio::awaitable<
          std::expected<gfs_master::GetWriteLeaseReply, grpc::Status>>;

  auto poll_get_file_chunks(gfs_master::GetFileChunksRequest &request)
      -> asio::awaitable<
          std::expected<gfs_master::GetFileChunksReply, grpc::Status>>;

  auto poll_read_chunk(const std::string &endpoint,
                       gfs_chunkserver::ReadChunkRequest &request)
      -> asio::awaitable<std::expected<std::string, grpc::Status>>;

  auto read_single_chunk(const std::string &path, std::uint64_t chunk_idx,
                         std::uint64_t chunk_offset,
                         std::uint64_t bytes_to_read)
      -> asio::awaitable<std::expected<std::string, ClientError>>;

  [[nodiscard]] auto grpc_context() noexcept -> agrpc::GrpcContext & {
    return *grpc_context_;
  }
  [[nodiscard]] auto io_context() noexcept -> asio::io_context & {
    return io_context_;
  }
  [[nodiscard]] auto thread_pool() noexcept -> asio::thread_pool & {
    return thread_pool_;
  }
  [[nodiscard]] auto client_id() const noexcept -> const std::string & {
    return client_id_;
  }
  [[nodiscard]] auto config() const noexcept -> const GfsConfig & {
    return config_;
  }

private:
  static auto generate_client_id() -> std::string;

  std::string master_endpoint_;
  GfsConfig config_;
  ClientOptions options_;
  std::string endpoint_; // optional: client host:port for closest-first sorting
  std::string rack_id_;  // optional: client rack for closest-first sorting
  std::atomic<bool> stopped_{false};

  std::string client_id_;
  std::atomic<std::uint64_t> data_id_seq_{1};
  std::atomic<std::uint64_t> record_seq_{1};

  std::unique_ptr<gfs_master::MasterService::Stub> master_stub_;

  std::mutex stubs_mutex_;
  std::unordered_map<std::string,
                     std::unique_ptr<gfs_chunkserver::ChunkserverService::Stub>>
      chunkserver_stubs_;

  std::mutex lease_cache_mutex_;
  std::unordered_map<ChunkCacheKey, LeaseEntry, ChunkCacheKeyHash> lease_cache_;

  std::mutex read_cache_mutex_;
  std::unordered_map<ChunkCacheKey, ChunkLocationEntry, ChunkCacheKeyHash>
      read_cache_;

  // Per-path tail chunk hint so concurrent/repeated appends skip known-full
  // chunks instead of probing from chunk_index 0.
  std::mutex append_hint_mutex_;
  std::unordered_map<std::string, std::uint64_t> append_chunk_hint_;

  // Async gRPC + io_context event loop
  asio::io_context io_context_;
  std::unique_ptr<agrpc::GrpcContext> grpc_context_;
  asio::executor_work_guard<asio::io_context::executor_type> work_guard_;
  std::jthread io_thread_;

  // Worker thread pool for CPU/heavy work offloaded from io_context_
  asio::thread_pool thread_pool_;
};

} // namespace gfs
