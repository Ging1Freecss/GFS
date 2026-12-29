#include "gfs_client.hpp"
#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_chunkserver.pb.h"

#include <agrpc/client_rpc.hpp>
#include <agrpc/grpc_executor.hpp>
#include <agrpc/run.hpp>
#include <boost/asio/ip/host_name.hpp>
#include <expected>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/status.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <string_view>

namespace gfs {

namespace {
std::atomic<std::uint64_t> g_client_instance_seq{1};

// Strip the ":port" suffix from an "ip:port" endpoint string.
auto extract_host(std::string_view endpoint) -> std::string_view {
  const auto colon = endpoint.rfind(':');
  if (colon == std::string_view::npos) {
    return endpoint;
  }
  return endpoint.substr(0, colon);
}

// Parse a dotted-quad IPv4 address (e.g. "10.0.1.12") into 4 bytes.
// Returns std::nullopt if the string is not a valid IPv4 address.
auto parse_ipv4(std::string_view host)
    -> std::optional<std::array<std::uint8_t, 4>> {
  std::array<std::uint8_t, 4> octets{};
  std::size_t pos = 0;

  // Step 1: Parse exactly 4 dot-separated octets (each 0..255).
  for (std::size_t i = 0; i < 4; ++i) {
    if (pos >= host.size()) {
      return std::nullopt;
    }

    // Step 2: Accumulate consecutive ASCII digits for this octet.
    std::uint32_t value = 0;
    std::size_t digits = 0;
    while (pos < host.size() && host[pos] != '.') {
      const char ch = host[pos];
      if (ch < '0' || ch > '9') {
        return std::nullopt;
      }
      value = value * 10u + static_cast<std::uint32_t>(ch - '0');
      if (value > 255u) {
        return std::nullopt; // Octet out of byte range.
      }
      ++digits;
      ++pos;
    }
    if (digits == 0) {
      return std::nullopt; // Reject empty octets like "10..0.1".
    }
    octets[i] = static_cast<std::uint8_t>(value);

    // Step 3: First 3 octets must be followed by a '.' separator.
    if (i < 3) {
      if (pos >= host.size() || host[pos] != '.') {
        return std::nullopt;
      }
      ++pos; // Skip '.'
    }
  }

  // Ensure no trailing junk remains after the 4th octet.
  if (pos != host.size()) {
    return std::nullopt;
  }
  return octets;
}

// Pack 4 IPv4 bytes into a big-endian 32-bit integer for numeric tie-breaking.
// e.g. 10.0.1.12 -> (10 << 24) | (0 << 16) | (1 << 8) | 12.
auto pack_ipv4(const std::array<std::uint8_t, 4> &o) -> std::uint32_t {
  return (static_cast<std::uint32_t>(o[0]) << 24) |
         (static_cast<std::uint32_t>(o[1]) << 16) |
         (static_cast<std::uint32_t>(o[2]) << 8) |
         static_cast<std::uint32_t>(o[3]);
}

// Estimate network distance between two endpoints as {tier, numeric_diff}:
//   tier 0 = exact same IP (same machine)
//   tier 1 = same /24 prefix (same rack/switch)
//   tier 2 = same /16 prefix (same cluster)
//   tier 3 = different prefix or non-IPv4 host
auto ip_distance(std::string_view ep_a, std::string_view ep_b)
    -> std::pair<int, std::uint32_t> {
  // Step 1: Compare hostnames/IPs directly (ignores port numbers).
  const auto host_a = extract_host(ep_a);
  const auto host_b = extract_host(ep_b);
  if (host_a == host_b) {
    return {0, 0};
  }

  // Step 2: Parse both hosts as IPv4; non-IPv4 hosts fall back to farthest
  // tier.
  const auto ip_a = parse_ipv4(host_a);
  const auto ip_b = parse_ipv4(host_b);
  if (!ip_a || !ip_b) {
    return {3, std::numeric_limits<std::uint32_t>::max()};
  }

  // Step 3: Count how many leading octets match (longest common IP prefix).
  int matched = 0;
  while (matched < 4 && (*ip_a)[matched] == (*ip_b)[matched]) {
    ++matched;
  }

  // Step 4: Map matching prefix length to a coarse topology distance tier.
  int tier = 3;
  if (matched == 4) {
    tier = 0;
  } else if (matched == 3) {
    tier = 1;
  } else if (matched == 2) {
    tier = 2;
  }

  // Step 5: Compute |a - b| as a deterministic tie-breaker within the same tier
  // (e.g. from 10.0.1.x, 10.0.2.x is preferred over 10.0.3.x).
  const std::uint32_t a_val = pack_ipv4(*ip_a);
  const std::uint32_t b_val = pack_ipv4(*ip_b);
  const std::uint32_t diff =
      (a_val > b_val) ? (a_val - b_val) : (b_val - a_val);
  return {tier, diff};
}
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

auto GfsClient::order_replicas_closest_first(
    const std::string &primary,
    const std::vector<std::string> &secondaries) const
    -> std::vector<std::string> {
  // Step 1: Collect a deduplicated list of all non-empty replica endpoints.
  // (PushData order doesn't need to start with Primary.)
  std::vector<std::string> remaining;
  remaining.reserve(1 + secondaries.size());
  if (!primary.empty()) {
    remaining.push_back(primary);
  }
  for (const auto &ep : secondaries) {
    if (!ep.empty() && ep != primary &&
        std::find(remaining.begin(), remaining.end(), ep) == remaining.end()) {
      remaining.push_back(ep);
    }
  }

  // Step 2: Greedy nearest-neighbor walk starting from the client's endpoint.
  // If endpoint_ is unset, keep the first replica as the starting point.
  std::vector<std::string> chain;
  chain.reserve(remaining.size());

  std::string current = endpoint_;
  while (!remaining.empty()) {
    // Step 3: Find the remaining replica closest to `current`.
    // Strict '<' preserves original order on exact ties (e.g. all 127.0.0.1).
    std::size_t best_idx = 0;
    if (!current.empty()) {
      auto best_dist = ip_distance(current, remaining[0]);
      for (std::size_t i = 1; i < remaining.size(); ++i) {
        const auto d = ip_distance(current, remaining[i]);
        if (d < best_dist) {
          best_dist = d;
          best_idx = i;
        }
      }
    }

    // Step 4: Append the chosen replica to the chain and advance from it.
    current = remaining[best_idx];
    chain.push_back(current);
    remaining.erase(remaining.begin() + static_cast<std::ptrdiff_t>(best_idx));
  }

  return chain;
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

auto GfsClient::poll_push_data(std::string_view data, std::uint64_t offset,
                               std::string endpoint,
                               std::vector<std::string> forward_chain)
    -> asio::awaitable<std::expected<gfs_chunkserver::PushAck, grpc::Status>> {
  using RPC = agrpc::ClientRPC<
      &gfs_chunkserver::ChunkserverService::Stub::PrepareAsyncPushData>;

  if (forward_chain.empty()) {
    co_return std::unexpected<grpc::Status>(
        grpc::Status(grpc::StatusCode::CANCELLED, "forward chain is empty"));
  }
  RPC rpc{grpc_context()};
  gfs_chunkserver::PushHeader header;
  header.set_data_id(generate_client_id());
  for (int i = 0; i < forward_chain.size(); i++) {
    const auto &hop = forward_chain[i];
    header.add_forward_chain(hop);
  }
  header.set_total_bytes(data.size());
  rpc.context().AddMetadata("x-gfs-push-header-bin",
                            header.SerializeAsString());

  gfs_chunkserver::PushAck response;
  auto stub_ = get_or_create_chunkserver_stub(forward_chain[0]);
  const bool start_ok = co_await rpc.start(*stub_, response);

  if (!start_ok) {
    co_return std::unexpected<grpc::Status>(
        grpc::Status(grpc::StatusCode::ABORTED, "error in rpc.start"));
  }

  std::uint64_t idx = offset;
  gfs_chunkserver::DataSlice slice;
  while (idx < data.size()) {
    std::uint64_t read_length =
        std::min(data.size() - idx, config_.checksum_block_size_bytes_);

    slice.set_payload(data.data() + idx, read_length);

    if (!(co_await rpc.write(slice))) {
      co_return std::unexpected<grpc::Status>(
          grpc::Status(grpc::StatusCode::ABORTED, "error in rpc.write"));
    }

    idx += read_length;
  }

  const grpc::Status status = co_await rpc.finish();

  if (!status.ok()) {
    co_return std::unexpected<grpc::Status>(status);
  }

  co_return response;
}

auto GfsClient::poll_commit_write(gfs_chunkserver::CommitWriteRequest &req,
                                  std::string primary_endpoint)
    -> asio::awaitable<
        std::expected<gfs_chunkserver::CommitWriteReply, grpc::Status>> {}
} // namespace gfs
