#include "chunkserver.hpp"
#include "common/status_mapping.hpp"
#include "gfs_master.pb.h"
#include "helper.hpp"
#include "storage/error.hpp"

#include <agrpc/client_rpc.hpp>
#include <agrpc/register_awaitable_rpc_handler.hpp>
#include <agrpc/run.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <chrono>
#include <expected>
#include <filesystem>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/support/status.h>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_set>
#include <vector>

namespace gfs {

Chunkserver::Chunkserver(Passkey, std::string server_id, std::string rack_id,
                         std::filesystem::path data_dir, std::string host,
                         std::string master_endpoint, GfsConfig config,
                         std::size_t num_threads, bool register_signals)
    : server_id_(std::move(server_id)), rack_id_(std::move(rack_id)),
      data_dir_(std::move(data_dir)), host_(std::move(host)),
      master_endpoint_(std::move(master_endpoint)), config_(std::move(config)),
      register_signals_(register_signals),
      master_stub_(gfs_master::MasterService::NewStub(grpc::CreateChannel(
          master_endpoint_, grpc::InsecureChannelCredentials()))),
      control_work_guard_(asio::make_work_guard(control_io_context_)),
      data_work_guard_(asio::make_work_guard(data_io_context_)),
      heartbeat_timer_(control_io_context_), thread_pool_(num_threads),
      store_strand_(asio::make_strand(thread_pool_)),
      chunk_store_(server_id_, data_dir_, config_) {

  grpc::ServerBuilder builder;

  control_grpc_context_ =
      std::make_unique<agrpc::GrpcContext>(builder.AddCompletionQueue());
  data_grpc_context_ =
      std::make_unique<agrpc::GrpcContext>(builder.AddCompletionQueue());
  control_grpc_context_->work_started();
  data_grpc_context_->work_started();

  builder.AddListeningPort(host_, grpc::InsecureServerCredentials(),
                           &bound_port_);
  builder.RegisterService(&chunkserver_service_);

  server_ = builder.BuildAndStart();
  if (!server_) {
    throw std::runtime_error("Failed to start Chunkserver gRPC server on " +
                             host_);
  }

  // Build advertised_endpoint_, replacing ephemeral port ":0" with bound_port_
  const auto colon_pos = host_.rfind(':');
  if (colon_pos != std::string::npos && host_.substr(colon_pos + 1) == "0") {
    advertised_endpoint_ =
        host_.substr(0, colon_pos + 1) + std::to_string(bound_port_);
  } else {
    advertised_endpoint_ = host_;
  }

  if (register_signals_) {
    server_shutdown_ = std::make_unique<helper::ServerShutdown>(
        *server_, *control_grpc_context_, &control_io_context_);
  }
}

Chunkserver::~Chunkserver() { stop(); }

void Chunkserver::init() {
  register_handlers();
  asio::co_spawn(
      control_io_context_,
      [self = shared_from_this()]() -> asio::awaitable<void> {
        co_await self->start_heart_beats();
      },
      asio::detached);
}

void Chunkserver::register_handlers() {
  agrpc::register_awaitable_rpc_handler<UpdateChunkVersionRPC>(
      *control_grpc_context_, chunkserver_service_,
      [self = shared_from_this()](
          UpdateChunkVersionRPC &rpc,
          gfs_chunkserver::UpdateChunkVersionRequest &request)
          -> asio::awaitable<void> {
        co_await self->handle_update_chunk_version(rpc, request);
      },
      helper::RethrowFirstArg{});
}

void Chunkserver::run() {
  data_thread_ = std::jthread([self = shared_from_this()]() {
    agrpc::run(*self->data_grpc_context_, self->data_io_context_);
  });

  agrpc::run(*control_grpc_context_, control_io_context_);
}

void Chunkserver::stop() {
  if (stopped_.exchange(true)) {
    return;
  }

  heartbeat_timer_.cancel();
  control_work_guard_.reset();
  data_work_guard_.reset();

  if (server_shutdown_) {
    server_shutdown_->shutdown();
  } else if (server_) {
    server_->Shutdown();
  }

  if (control_grpc_context_) {
    control_grpc_context_->stop();
  }
  if (data_grpc_context_) {
    data_grpc_context_->stop();
  }
  control_io_context_.stop();
  data_io_context_.stop();

  if (data_thread_.joinable()) {
    data_thread_.join();
  }
  thread_pool_.join();
}

auto Chunkserver::handle_update_chunk_version(
    UpdateChunkVersionRPC &rpc, gfs_chunkserver::UpdateChunkVersionRequest &req)
    -> asio::awaitable<void> {

  std::uint64_t chunk_handle = req.chunk_handle();
  std::uint64_t chunk_version = req.new_version();
  bool create_if_missing = req.create_if_missing();
  std::int64_t lease_ttl_ms = req.lease_ttl_ms();
  bool is_primary = req.is_primary();

  auto res = co_await asio::co_spawn(
      store_strand_,
      [self = shared_from_this(), chunk_handle, chunk_version,
       create_if_missing]()
          -> asio::awaitable<std::expected<void, StorageError>> {
        co_return self->chunk_store_.update_version(chunk_handle, chunk_version,
                                                    create_if_missing);
      },
      asio::use_awaitable);

  if (!res) {
    gfs_chunkserver::UpdateChunkVersionReply reply;
    reply.set_status(to_mutation_status(res.error()));
    reply.set_error_message(std::string{to_string(res.error())});
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  if (is_primary) {
    auto now = std::chrono::steady_clock::now();
    active_leases_[chunk_handle] = ActiveLease{
        chunk_version, now + std::chrono::milliseconds{lease_ttl_ms}, false};
  } else {
    active_leases_.erase(chunk_handle);
  }

  gfs_chunkserver::UpdateChunkVersionReply reply;
  reply.set_status(gfs_chunkserver::MutationStatus::MUTATION_OK);
  co_await rpc.finish(reply, grpc::Status::OK);
}

/*
  message HeartbeatRequest {
  string server_id = 1;
  string endpoint = 2; // advertised host:port

  // which rack the server lives in so
  // placement policy can spread the 3
  // replicas across different racks
  string rack_id = 3;

  // remaining local disk space , the master
  // uses this for creattion and rebalancing
  uint64 disk_free_bytes = 4;


  bool is_full_report = 5;

  repeated ChunkReport chunks = 6;

  // chunkserver put its chunk handle for which it is primary
  repeated uint64 lease_extend_handles = 7;
}
*/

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
    std::uint64_t disk_free = std::filesystem::space(data_dir_, fs_ec).available;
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

} // namespace gfs
