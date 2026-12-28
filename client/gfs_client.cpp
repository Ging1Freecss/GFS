#include "gfs_client.hpp"

#include <agrpc/grpc_executor.hpp>
#include <agrpc/run.hpp>
#include <boost/asio/ip/host_name.hpp>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <unistd.h>

#include <algorithm>

namespace gfs {

namespace {
std::atomic<std::uint64_t> g_client_instance_seq{1};
} // namespace

auto GfsClient::generate_client_id() -> std::string {
  std::string host = "localhost";
  boost::system::error_code ec;
  if (auto h = boost::asio::ip::host_name(ec); !ec && !h.empty()) {
    host = std::move(h);
  }
  const std::uint64_t inst = g_client_instance_seq.fetch_add(1);
  return host + "-" + std::to_string(::getpid()) + "-" + std::to_string(inst);
}

GfsClient::GfsClient(std::string master_endpoint, GfsConfig config,
                     ClientOptions options, std::size_t num_threads,
                     std::string endpoint, std::string rack_id)
    : master_endpoint_(std::move(master_endpoint)), config_(std::move(config)),
      options_(std::move(options)), endpoint_(std::move(endpoint)),
      rack_id_(std::move(rack_id)), client_id_(generate_client_id()),
      master_stub_(gfs_master::MasterService::NewStub(grpc::CreateChannel(
          master_endpoint_, grpc::InsecureChannelCredentials()))),
      grpc_context_(std::make_unique<agrpc::GrpcContext>()),
      work_guard_(asio::make_work_guard(io_context_)),
      thread_pool_(num_threads) {

  grpc_context_->work_started();

  io_thread_ =
      std::jthread([this]() { agrpc::run(*grpc_context_, io_context_); });
}

GfsClient::~GfsClient() { stop(); }

void GfsClient::stop() {
  if (stopped_.exchange(true)) {
    return;
  }

  work_guard_.reset();
  if (grpc_context_) {
    grpc_context_->stop();
  }
  io_context_.stop();

  if (io_thread_.joinable()) {
    io_thread_.join();
  }
  thread_pool_.join();
}

auto GfsClient::get_or_create_chunkserver_stub(const std::string &endpoint)
    -> gfs_chunkserver::ChunkserverService::Stub * {
  std::lock_guard<std::mutex> lk{stubs_mutex_};
  auto it = chunkserver_stubs_.find(endpoint);
  if (it != chunkserver_stubs_.end()) {
    return it->second.get();
  }
  auto channel =
      grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
  auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);
  auto [inserted, _] = chunkserver_stubs_.emplace(endpoint, std::move(stub));
  return inserted->second.get();
}

auto GfsClient::make_unique_data_id() -> std::string {
  return client_id_ + "_" + std::to_string(data_id_seq_.fetch_add(1));
}

auto GfsClient::get_cached_lease(const std::string &path,
                                 std::uint64_t chunk_index)
    -> std::optional<LeaseEntry> {
  std::lock_guard<std::mutex> lk{lease_cache_mutex_};
  const ChunkCacheKey key{path, chunk_index};
  auto it = lease_cache_.find(key);
  if (it == lease_cache_.end()) {
    return std::nullopt;
  }
  if (std::chrono::steady_clock::now() >= it->second.local_expiry) {
    lease_cache_.erase(it);
    return std::nullopt;
  }
  return it->second;
}

void GfsClient::put_cached_lease(const std::string &path,
                                 std::uint64_t chunk_index,
                                 const gfs_master::GetWriteLeaseReply &reply) {
  const auto ttl = std::chrono::milliseconds(
      std::max<std::int64_t>(0, reply.lease_ttl_ms()));
  const auto margin = std::min<std::chrono::milliseconds>(
      std::chrono::milliseconds(500), ttl / 10);

  LeaseEntry entry;
  entry.chunk_handle = reply.chunk_handle();
  entry.chunk_version = reply.chunk_version();
  entry.primary_endpoint = reply.primary_endpoint();
  entry.secondary_endpoints.assign(reply.secondary_endpoint().begin(),
                                   reply.secondary_endpoint().end());
  entry.local_expiry = std::chrono::steady_clock::now() + (ttl - margin);

  std::lock_guard<std::mutex> lk{lease_cache_mutex_};
  lease_cache_[ChunkCacheKey{path, chunk_index}] = std::move(entry);
}

void GfsClient::invalidate_lease(const std::string &path,
                                 std::uint64_t chunk_index) {
  std::lock_guard<std::mutex> lk{lease_cache_mutex_};
  lease_cache_.erase(ChunkCacheKey{path, chunk_index});
}

auto GfsClient::get_cached_read_location(const std::string &path,
                                         std::uint64_t chunk_index)
    -> std::optional<ChunkLocationEntry> {
  std::lock_guard<std::mutex> lk{read_cache_mutex_};
  const ChunkCacheKey key{path, chunk_index};
  auto it = read_cache_.find(key);
  if (it == read_cache_.end()) {
    return std::nullopt;
  }
  if (std::chrono::steady_clock::now() >= it->second.local_expiry) {
    read_cache_.erase(it);
    return std::nullopt;
  }
  return it->second;
}

void GfsClient::put_cached_read_location(const std::string &path,
                                         const gfs_master::ChunkLocation &loc) {
  ChunkLocationEntry entry;
  entry.chunk_handle = loc.chunk_handle();
  entry.chunk_version = loc.chunk_version();
  entry.replica_endpoints.assign(loc.replica_endpoints().begin(),
                                 loc.replica_endpoints().end());
  entry.local_expiry =
      std::chrono::steady_clock::now() + options_.read_cache_ttl;

  std::lock_guard<std::mutex> lk{read_cache_mutex_};
  read_cache_[ChunkCacheKey{path, loc.chunk_index()}] = std::move(entry);
}

void GfsClient::invalidate_read_location(const std::string &path,
                                         std::uint64_t chunk_index) {
  std::lock_guard<std::mutex> lk{read_cache_mutex_};
  read_cache_.erase(ChunkCacheKey{path, chunk_index});
}

} // namespace gfs
