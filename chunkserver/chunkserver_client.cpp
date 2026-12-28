#include "chunkserver.hpp"
#include "gfs_chunkserver.pb.h"
#include "gfs_master.pb.h"

#include <agrpc/client_rpc.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/detail/error_code.hpp>
#include <chrono>
#include <expected>
#include <filesystem>
#include <grpcpp/client_context.h>
#include <grpcpp/support/status.h>
#include <string>
#include <system_error>
#include <unordered_set>
#include <vector>

namespace gfs {

auto Chunkserver::start_heart_beats() -> asio::awaitable<void> {
  using HeartbeatRPC =
      agrpc::ClientRPC<&gfs_master::MasterService::Stub::PrepareAsyncHeartbeat>;

  bool needs_full_report = true;
  while (true) {
    const auto now = std::chrono::steady_clock::now();

    gfs_master::HeartbeatRequest request;
    request.set_endpoint(advertised_endpoint_);
    request.set_server_id(server_id_);
    request.set_rack_id(rack_id_);

    std::error_code fs_ec;
    std::uint64_t disk_free =
        std::filesystem::space(data_dir_, fs_ec).available;
    if (fs_ec) {
      disk_free = 0;
    }
    request.set_disk_free_bytes(disk_free);
    request.set_is_full_report(needs_full_report);

    if (needs_full_report) {
      auto chunks = co_await asio::co_spawn(
          store_strand_,
          [self = shared_from_this()]()
              -> asio::awaitable<std::vector<ChunkSummary>> {
            co_return self->chunk_store_.list_chunks();
          },
          asio::use_awaitable);

      for (const auto &summary : chunks) {
        auto *cr = request.add_chunks();
        cr->set_chunk_handle(summary.chunk_handle);
        cr->set_chunk_version(summary.chunk_version);
        cr->set_chunk_size(summary.chunk_size);
        cr->set_is_corrupted(summary.is_corrupted);
      }
    }

    // Drop locally expired leases; only extend leases that were mutated
    // since the previous heartbeat.
    std::vector<std::uint64_t> sent_extends;
    for (auto it = active_leases_.begin(); it != active_leases_.end();) {
      if (now >= it->second.local_expiry) {
        it = active_leases_.erase(it);
        continue;
      }
      if (it->second.dirty_since_last_hb) {
        request.add_lease_extend_handles(it->first);
        sent_extends.push_back(it->first);
        it->second.dirty_since_last_hb = false;
      }
      ++it;
    }

    grpc::ClientContext client_context;
    client_context.set_deadline(std::chrono::system_clock::now() +
                                std::chrono::seconds(2));

    gfs_master::HeartbeatReply reply;
    grpc::Status status = co_await HeartbeatRPC::request(
        *control_grpc_context_, *master_stub_, client_context, request, reply);

    if (!status.ok() || !reply.acknowledges()) {
      needs_full_report = true;
    } else {
      needs_full_report = false;

      // Delete stale or orphaned chunks reported by the Master.
      for (std::uint64_t h : reply.delete_chunk_handles()) {
        active_leases_.erase(h);
        co_await asio::co_spawn(
            store_strand_,
            [self = shared_from_this(), h]() -> asio::awaitable<void> {
              auto del_res = self->chunk_store_.delete_chunk(h);
              (void)del_res;
              co_return;
            },
            asio::use_awaitable);
      }

      // Reconcile lease extension replies.
      if (!sent_extends.empty()) {
        std::unordered_set<std::uint64_t> extended(
            reply.extended_lease_handles().begin(),
            reply.extended_lease_handles().end());
        const auto new_expiry = now + config_.lease_timeout_;
        for (std::uint64_t h : sent_extends) {
          if (extended.contains(h)) {
            if (auto it = active_leases_.find(h); it != active_leases_.end()) {
              it->second.local_expiry = new_expiry;
            }
          } else {
            active_leases_.erase(h);
          }
        }
      }
    }

    if (stopped_.load()) {
      co_return;
    }

    heartbeat_timer_.expires_after(config_.heartbeat_interval_);
    boost::system::error_code timer_ec;
    co_await heartbeat_timer_.async_wait(
        asio::redirect_error(asio::use_awaitable, timer_ec));
    if (timer_ec) {
      co_return;
    }
  }
}

auto Chunkserver::poll_push_data(gfs_chunkserver::DataSlice &data,
                                 std::string &endpoint,
                                 gfs_chunkserver::PushHeader &header,
                                 ClientStreamingPushDataRPC &rpc)
    -> asio::awaitable<std::expected<void, gfs_chunkserver::MutationStatus>> {
  rpc.context().AddMetadata("x-gfs-push-header-bin",
                            header.SerializeAsString());
  if (co_await rpc.write(data)) {
    co_return std::expected<void, gfs_chunkserver::MutationStatus>{};
  }
  co_return std::unexpected(gfs_chunkserver::MutationStatus::IO_ERROR);
}

auto Chunkserver::poll_apply_mutation(
    gfs_chunkserver::ApplyMutationRequest &req, std::string endpoint)
    -> asio::awaitable<gfs_chunkserver::ApplyMutationReply> {
  using RPC = agrpc::ClientRPC<
      &gfs_chunkserver::ChunkserverService::Stub::PrepareAsyncApplyMutation>;

  gfs_chunkserver::ChunkserverService::Stub *stub =
      get_or_create_control_stub(endpoint);

  grpc::ClientContext client_context;
  // Slightly longer than the Secondary's 5s pending-wait timer so the
  // Secondary can reply with a structured REPLICA_FAILED before deadline.
  client_context.set_deadline(std::chrono::system_clock::now() +
                              std::chrono::seconds(6));

  gfs_chunkserver::ApplyMutationReply reply;
  grpc::Status status = co_await RPC::request(*control_grpc_context_, *stub,
                                              client_context, req, reply);

  if (!status.ok()) {
    reply.set_status(gfs_chunkserver::MutationStatus::REPLICA_FAILED);
    reply.set_error_message(status.error_message().empty()
                                ? "ApplyMutation RPC failed"
                                : status.error_message());
  }

  co_return reply;
}

} // namespace gfs
