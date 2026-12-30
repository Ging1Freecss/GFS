#include "gfs_client.hpp"

#include <agrpc/client_rpc.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <grpcpp/client_context.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <expected>
#include <future>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace gfs {

auto GfsClient::poll_push_data(std::string_view data, std::uint64_t offset,
                               std::string endpoint,
                               std::vector<std::string> forward_chain,
                               std::string data_id)
    -> asio::awaitable<std::expected<gfs_chunkserver::PushAck, grpc::Status>> {
  using RPC = agrpc::ClientRPC<
      &gfs_chunkserver::ChunkserverService::Stub::PrepareAsyncPushData>;

  if (forward_chain.empty()) {
    co_return std::unexpected<grpc::Status>(
        grpc::Status(grpc::StatusCode::CANCELLED, "forward chain is empty"));
  }
  RPC rpc{grpc_context()};
  gfs_chunkserver::PushHeader header;
  header.set_data_id(data_id);
  for (int i = 1; i < forward_chain.size(); i++) {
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
        std::expected<gfs_chunkserver::CommitWriteReply, grpc::Status>> {

  using RPC = agrpc::ClientRPC<
      &gfs_chunkserver::ChunkserverService::Stub::PrepareAsyncCommitWrite>;

  grpc::ClientContext client_context;
  client_context.set_deadline(std::chrono::system_clock::now() +
                              std::chrono::seconds(6));

  auto stub_ = get_or_create_chunkserver_stub(primary_endpoint);
  gfs_chunkserver::CommitWriteReply reply;

  grpc::Status status =
      co_await RPC::request(*grpc_context_, *stub_, client_context, req, reply);

  if (!status.ok()) {
    co_return std::unexpected(status);
  }

  co_return reply;
}

auto GfsClient::poll_get_write_lease(gfs_master::GetWriteLeaseRequest &request)
    -> asio::awaitable<
        std::expected<gfs_master::GetWriteLeaseReply, grpc::Status>> {
  using RPC = agrpc::ClientRPC<
      &gfs_master::MasterService::Stub::PrepareAsyncGetWriteLease>;

  grpc::ClientContext client_context;
  client_context.set_deadline(std::chrono::system_clock::now() +
                              std::chrono::seconds(6));

  gfs_master::GetWriteLeaseReply reply;
  grpc::Status status = co_await RPC::request(*grpc_context_, *master_stub_,
                                              client_context, request, reply);

  if (!status.ok()) {
    co_return std::unexpected(status);
  }

  co_return reply;
}

auto GfsClient::write_single_chunk(const std::string &path,
                                   std::uint64_t chunk_index,
                                   std::uint64_t chunk_offset,
                                   std::string_view slice)
    -> asio::awaitable<std::expected<void, ClientError>> {
  int tier1_attempts = 0; // re-use cached lease
  int tier2_attempts = 0; // ask master for write lease

  auto retry_tier2 = [&]() -> asio::awaitable<bool> {
    invalidate_lease(path, chunk_index);
    tier1_attempts = 0;
    if (++tier2_attempts >= options_.max_tier2_retries) {
      co_return false; // exhausted -> caller returns ClientError
    }
    asio::steady_timer timer{*grpc_context_};
    timer.expires_after(
        options_.tier2_backoff); // or exponential: tier2_backoff * (1 <<
                                 // (tier2_attempts - 1))
    co_await timer.async_wait(asio::use_awaitable);
    co_return true;
  };

  auto retry_tier1 = [&]() -> asio::awaitable<bool> {
    if (++tier1_attempts >= options_.max_tier1_retries) {
      co_return false; // exhausted -> escalate to Tier 2
    }
    asio::steady_timer timer{*grpc_context_};
    timer.expires_after(options_.tier1_backoff);
    co_await timer.async_wait(asio::use_awaitable);
    co_return true;
  };

  while (true) {

    // get lease of the chunk
    std::optional<LeaseEntry> lease = get_cached_lease(path, chunk_index);

    if (!lease) {
      std::cout << "[Client " << client_id_ << "] Step 1-2: Lease CACHE MISS"
                << " path=" << path << " chunk_idx=" << chunk_index
                << " -> asking Master\n";
      gfs_master::GetWriteLeaseRequest lease_request;
      lease_request.set_path(path);
      lease_request.set_chunk_index(chunk_index);
      lease_request.set_create_if_missing(true);
      auto write_lease_res = co_await poll_get_write_lease(lease_request);

      if (!write_lease_res) {
        std::cout << write_lease_res.error().error_message() << std::endl;
        if (!(co_await retry_tier2())) {
          co_return std::unexpected(
              ClientError{.message = "GetWriteLease RPC failed: " +
                                     write_lease_res.error().error_message()});
        }
        continue;
      }

      auto write_lease_reply = std::move(write_lease_res.value());

      if (write_lease_reply.status() != gfs_master::MasterStatus::MASTER_OK) {
        std::cout << "master status is not ok when asking for lease"
                  << std::endl;
        if (!(co_await retry_tier2())) {
          co_return std::unexpected(
              ClientError{.message = "GetWriteLease rejected by master: " +
                                     write_lease_reply.error_message()});
        }
        continue;
      }

      put_cached_lease(path, chunk_index, write_lease_reply);

      lease = get_cached_lease(path, chunk_index);
      if (!lease) {
        if (!(co_await retry_tier2())) {
          co_return std::unexpected(ClientError{
              .message = "Received immediately-expired lease from master"});
        }
        continue;
      }
    }

    // write to chunkserver PushData
    std::vector<std::string> replica = order_replicas_closest_first(
        lease->primary_endpoint, lease->secondary_endpoints);
    if (replica.empty()) {
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(
            ClientError{.message = "No replicas returned for chunk"});
      }
      continue;
    }

    std::string data_id = make_unique_data_id();

    std::cout << "[Client " << client_id_ << "] Step 3: PushData data_id="
              << data_id << " chunk_idx=" << chunk_index
              << " handle=" << lease->chunk_handle
              << " v=" << lease->chunk_version
              << " bytes=" << slice.size() << " chain=[";
    for (std::size_t i = 0; i < replica.size(); ++i) {
      if (i > 0) std::cout << " -> ";
      std::cout << replica[i];
    }
    std::cout << "]\n";

    auto res_push_data =
        co_await poll_push_data(slice, 0, replica[0], replica, data_id);

    if (!res_push_data) {
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(
            ClientError{.message = "tier2_attempts limit exceeds"});
      }
      continue;
    }

    auto push_data = std::move(res_push_data.value());

    if (!push_data.ok()) {

      if (!(co_await retry_tier2())) {
        co_return std::unexpected(
            ClientError{.message = "tier2_attempts limit exceeds"});
      }
      continue;
    }

    std::cout << "[Client " << client_id_ << "] Step 4: CommitWrite data_id="
              << data_id << " handle=" << lease->chunk_handle
              << " v=" << lease->chunk_version
              << " off=" << chunk_offset << " len=" << slice.size()
              << " -> primary=" << lease->primary_endpoint << "\n";
    gfs_chunkserver::CommitWriteRequest req;
    req.set_chunk_handle(lease->chunk_handle);
    req.set_chunk_version(lease->chunk_version);
    req.set_data_id(data_id);
    req.set_offset(chunk_offset);
    req.set_length(slice.size());
    for (const auto &ep : lease->secondary_endpoints) {
      req.add_secondary_endpoints(ep);
    }

    auto res_commit_write =
        co_await poll_commit_write(req, lease->primary_endpoint);

    // Primary unreachable / gRPC error / deadline exceeded -> Tier 2 retry
    if (!res_commit_write) {
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(
            ClientError{.message = "CommitWrite RPC failed: " +
                                   res_commit_write.error().error_message()});
      }
      continue;
    }

    const auto status = res_commit_write->status();

    if (status == gfs_chunkserver::MutationStatus::MUTATION_OK) {
      std::cout << "[Client " << client_id_ << "] Step 7: CommitWrite data_id="
                << data_id << " -> MUTATION_OK\n";
      co_return std::expected<void, ClientError>{};
    }

    // Ownership / version mismatch -> Tier 2 (invalidate cache, ask Master)
    if (status == gfs_chunkserver::MutationStatus::NOT_LEASE_HOLDER ||
        status == gfs_chunkserver::MutationStatus::STALE_VERSION ||
        status == gfs_chunkserver::MutationStatus::CHUNK_NOT_FOUND) {
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(
            ClientError{.message = "CommitWrite failed (Tier 2 exhausted): " +
                                   res_commit_write->error_message()});
      }
      continue;
    }

    // Transient buffer/replica error -> Tier 1 to Tier 2 if
    // exhausted
    if (status == gfs_chunkserver::MutationStatus::BUFFER_EXPIRED ||
        status == gfs_chunkserver::MutationStatus::REPLICA_FAILED) {
      if (co_await retry_tier1()) {
        continue; // Keep cached lease, restart from Step 3 (PushData)
      }
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(ClientError{
            .message = "CommitWrite failed (Tier 1 & 2 exhausted): " +
                       res_commit_write->error_message()});
      }
      continue;
    }

    //  Non-retryable (INVALID_ARGUMENT, IO_ERROR, etc.)
    co_return std::unexpected(
        ClientError{.message = "CommitWrite non-retryable error: " +
                               res_commit_write->error_message()});
  }
}

auto GfsClient::write_async(const std::string &path, std::uint64_t file_offset,
                            std::string_view data)
    -> asio::awaitable<std::expected<void, ClientError>> {
  std::size_t pos = 0;
  while (pos < data.size()) {
    const std::uint64_t chunk_idx =
        (file_offset + pos) / config_.chunk_size_bytes_;
    const std::uint64_t chunk_offset =
        (file_offset + pos) % config_.chunk_size_bytes_;
    const std::size_t slice_len =
        static_cast<std::size_t>(std::min<std::uint64_t>(
            data.size() - pos, config_.chunk_size_bytes_ - chunk_offset));

    auto res = co_await write_single_chunk(path, chunk_idx, chunk_offset,
                                           data.substr(pos, slice_len));
    if (!res) {
      co_return std::unexpected(res.error());
    }
    pos += slice_len;
  }
  co_return std::expected<void, ClientError>{};
}

auto GfsClient::write(const std::string &path, std::uint64_t file_offset,
                      std::string_view data)
    -> std::expected<void, ClientError> {
  std::promise<std::expected<void, ClientError>> prom;
  auto fut = prom.get_future();
  asio::co_spawn(
      io_context_,
      [this, &path, file_offset, data, &prom]() -> asio::awaitable<void> {
        prom.set_value(co_await write_async(path, file_offset, data));
      },
      asio::detached);
  return fut.get();
}

} // namespace gfs
