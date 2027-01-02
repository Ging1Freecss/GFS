#include "master_server.hpp"
#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_chunkserver.pb.h"
#include "gfs_master.pb.h"
#include "helper.hpp"
#include "master_state.hpp"

#include <agrpc/client_rpc.hpp>
#include <agrpc/register_awaitable_rpc_handler.hpp>
#include <agrpc/run.hpp>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <chrono>
#include <expected>
#include <filesystem>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/server_builder.h>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <tuple>

namespace gfs {

MasterServer::MasterServer(Passkey, std::string host,
                           std::shared_ptr<MasterState> state,
                           std::size_t num_threads, bool register_signals,
                           std::chrono::milliseconds watchdog_interval,
                           std::chrono::milliseconds gc_interval,
                           std::chrono::milliseconds checkpoint_interval)
    : host_(std::move(host)), register_signals_(register_signals),
      watchdog_interval_(watchdog_interval), gc_interval_(gc_interval),
      checkpoint_interval_(checkpoint_interval),
      control_work_guard_(asio::make_work_guard(control_io_context_)),
      thread_pool_(num_threads), timer_(control_io_context_),
      state_(std::move(state)) {

  grpc::ServerBuilder builder;

  control_grpc_context_ =
      std::make_unique<agrpc::GrpcContext>(builder.AddCompletionQueue());
  control_grpc_context_->work_started();

  builder.AddListeningPort(host_, grpc::InsecureServerCredentials(),
                           &bound_port_);
  builder.RegisterService(&gfs_master_service_);

  server_ = builder.BuildAndStart();
  if (!server_) {
    throw std::runtime_error("Failed to start gRPC server on " + host_);
  }

  if (register_signals_) {
    server_shutdown_ = std::make_unique<helper::ServerShutdown>(
        *server_, *control_grpc_context_, &control_io_context_);
  }

  auto now = std::chrono::steady_clock::now();
  last_gc_time_ = now;
  last_checkpoint_time_ = now;
}

MasterServer::~MasterServer() { stop(); }

void MasterServer::init() {
  register_handlers();
  asio::co_spawn(
      timer_.get_executor(),
      [self = shared_from_this()]() -> asio::awaitable<void> {
        co_await self->scheduleRecurringTasks();
      },
      asio::detached);
}

void MasterServer::run() {
  agrpc::run(*control_grpc_context_, control_io_context_);
}

void MasterServer::stop() {
  if (stopped_.exchange(true)) {
    return;
  }

  timer_.cancel();
  control_work_guard_.reset();

  if (server_shutdown_) {
    server_shutdown_->shutdown();
  } else if (server_) {
    server_->Shutdown();
  }

  if (control_grpc_context_) {
    control_grpc_context_->stop();
  }
  control_io_context_.stop();
  thread_pool_.join();
}

void MasterServer::register_handlers() {
  agrpc::register_awaitable_rpc_handler<CreateFileRPC>(
      *control_grpc_context_, gfs_master_service_,
      [self = shared_from_this()](
          CreateFileRPC &rpc,
          gfs_master::CreateFileRequest &request) -> asio::awaitable<void> {
        co_await self->handle_create_file(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<MkdirRPC>(
      *control_grpc_context_, gfs_master_service_,
      [self = shared_from_this()](
          MkdirRPC &rpc,
          gfs_master::MkdirRequest &request) -> asio::awaitable<void> {
        co_await self->handle_mkdir(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<DeleteFileRPC>(
      *control_grpc_context_, gfs_master_service_,
      [self = shared_from_this()](
          DeleteFileRPC &rpc,
          gfs_master::DeleteFileRequest &request) -> asio::awaitable<void> {
        co_await self->handle_delete_file(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<SnapshotRPC>(
      *control_grpc_context_, gfs_master_service_,
      [self = shared_from_this()](
          SnapshotRPC &rpc,
          gfs_master::SnapshotRequest &request) -> asio::awaitable<void> {
        co_await self->handle_snapshot(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<GetFileChunksRPC>(
      *control_grpc_context_, gfs_master_service_,
      [self = shared_from_this()](
          GetFileChunksRPC &rpc,
          gfs_master::GetFileChunksRequest &request) -> asio::awaitable<void> {
        co_await self->handle_get_file_chunks(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<HeartbeatRPC>(
      *control_grpc_context_, gfs_master_service_,
      [self = shared_from_this()](
          HeartbeatRPC &rpc,
          gfs_master::HeartbeatRequest &request) -> asio::awaitable<void> {
        co_await self->handle_heart_beat(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<GetWriteLeaseRPC>(
      *control_grpc_context_, gfs_master_service_,
      [self = shared_from_this()](
          GetWriteLeaseRPC &rpc,
          gfs_master::GetWriteLeaseRequest &request) -> asio::awaitable<void> {
        co_await self->handle_get_write_lease(rpc, request);
      },
      helper::RethrowFirstArg{});
}

void MasterServer::run_watchdog() {
  auto now = std::chrono::steady_clock::now();
  if (state_) {
    state_->ReapDeadChunkservers(now);
    state_->ExpireLeases(now);
    state_->ScheduleReReplication(now);

    if (gc_interval_ > std::chrono::milliseconds(0) &&
        (now - last_gc_time_) >= gc_interval_ &&
        !gc_in_flight_.exchange(true)) {
      last_gc_time_ = now;
      asio::co_spawn(
          thread_pool_,
          [self = shared_from_this()]() -> asio::awaitable<void> {
            auto res = self->state_->GarbageCollectHiddenFiles();

            if (!res) {
              std::cerr << "error in garbage collection " << res.error()
                        << std::endl;
            } else if (res.value() > 0) {
              std::cout << "garbage collected " << res.value() << std::endl;
            }

            self->gc_in_flight_.store(false);
            co_return;
          },
          asio::detached);
    }

    if (checkpoint_interval_ > std::chrono::milliseconds(0) &&
        (now - last_checkpoint_time_) >= checkpoint_interval_ &&
        !checkpoint_in_flight_.exchange(true)) {
      last_checkpoint_time_ = now;
      asio::co_spawn(
          thread_pool_,
          [self = shared_from_this()]() -> asio::awaitable<void> {
            auto res = self->state_->CreateCheckpoint();

            if (!res) {
              std::cerr << "error in creating checkpoint " << res.error()
                        << std::endl;
            } else {
              std::cout << "checkpoint creation successful " << std::endl;
            }

            self->checkpoint_in_flight_.store(false);
            co_return;
          },
          asio::detached);
    }
  }
}

auto MasterServer::scheduleRecurringTasks() -> asio::awaitable<void> {
  while (true) {
    run_watchdog();
    timer_.expires_after(watchdog_interval_);

    boost::system::error_code ec;
    co_await timer_.async_wait(asio::redirect_error(asio::use_awaitable, ec));
    if (ec) {
      co_return;
    }
  }
}

auto MasterServer::handle_create_file(CreateFileRPC &rpc,
                                      gfs_master::CreateFileRequest &request)
    -> asio::awaitable<void> {

  gfs_master::CreateFileReply reply;
  if (request.path().empty()) {
    reply.set_status(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    reply.set_error_message("path must not be empty");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  auto res = co_await asio::co_spawn(
      thread_pool_,
      [self = shared_from_this(), path = std::filesystem::path{request.path()},
       replication_factor = request.replication_factor()]()
          -> asio::awaitable<std::expected<void, gfs_master::MasterStatus>> {
        co_return self->state_->CreateFile(path, replication_factor);
      },
      asio::use_awaitable);

  if (!res) {
    reply.set_status(res.error());
    reply.set_error_message("CreateFile failed");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  reply.set_status(gfs_master::MasterStatus::MASTER_OK);
  std::cout << "[Master] CreateFile path=" << request.path()
            << " rf=" << request.replication_factor() << " -> MASTER_OK\n";
  co_await rpc.finish(reply, grpc::Status::OK);
}

auto MasterServer::handle_mkdir(MkdirRPC &rpc,
                                gfs_master::MkdirRequest &request)
    -> asio::awaitable<void> {
  gfs_master::MkdirReply reply;
  if (request.path().empty()) {
    reply.set_status(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    reply.set_error_message("path must not be empty");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  auto res = co_await asio::co_spawn(
      thread_pool_,
      [self = shared_from_this(),
       path = std::filesystem::path{request.path()}]()
          -> asio::awaitable<std::expected<void, gfs_master::MasterStatus>> {
        co_return self->state_->Mkdir(path);
      },
      asio::use_awaitable);

  if (!res) {
    reply.set_status(res.error());
    reply.set_error_message("Mkdir failed");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  reply.set_status(gfs_master::MasterStatus::MASTER_OK);
  std::cout << "[Master] Mkdir path=" << request.path() << " -> MASTER_OK\n";
  co_await rpc.finish(reply, grpc::Status::OK);
}

auto MasterServer::handle_delete_file(DeleteFileRPC &rpc,
                                      gfs_master::DeleteFileRequest &request)
    -> asio::awaitable<void> {
  gfs_master::DeleteFileReply reply;
  if (request.path().empty()) {
    reply.set_status(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    reply.set_error_message("path must not be empty");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  auto res = co_await asio::co_spawn(
      thread_pool_,
      [self = shared_from_this(), path = request.path()]()
          -> asio::awaitable<std::expected<void, gfs_master::MasterStatus>> {
        co_return self->state_->DeleteFile(path);
      },
      asio::use_awaitable);

  if (!res) {
    reply.set_status(res.error());
    reply.set_error_message("DeleteFile failed");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  reply.set_status(gfs_master::MasterStatus::MASTER_OK);
  std::cout << "[Master] DeleteFile path=" << request.path()
            << " -> MASTER_OK\n";
  co_await rpc.finish(reply, grpc::Status::OK);
}

namespace {
auto normalize_gate_path(std::string_view p) -> std::string {
  while (p.size() > 1 && p.back() == '/') {
    p.remove_suffix(1);
  }
  return std::string{p};
}

auto gate_paths_overlap(std::string_view a, std::string_view b) -> bool {
  if (a == "/" || b == "/" || a == b) {
    return true;
  }
  if (a.size() < b.size()) {
    return b.starts_with(a) && b[a.size()] == '/';
  }
  return a.starts_with(b) && a[b.size()] == '/';
}
} // namespace

auto MasterServer::handle_snapshot(SnapshotRPC &rpc,
                                   gfs_master::SnapshotRequest &request)
    -> asio::awaitable<void> {
  gfs_master::SnapshotReply reply;
  if (request.src_path().empty() || request.dst_path().empty()) {
    reply.set_status(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    reply.set_error_message("src_path and dst_path must not be empty");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  auto ex = co_await asio::this_coro::executor;
  const std::string gate_path = normalize_gate_path(request.src_path());

  // Non-blocking async gate held across Steps 1-3 so no GetWriteLease (on
  // leased or unleased chunks) or overlapping Snapshot can slip between
  // RevokeLeasesForSnapshot and state_->Snapshot().
  while (true) {
    std::shared_ptr<SyncChannel> waiter;
    for (const auto &[active_path, ch] : in_flight_snapshots_) {
      if (gate_paths_overlap(gate_path, active_path)) {
        waiter = ch;
        break;
      }
    }
    if (!waiter) {
      break;
    }
    co_await waiter->async_receive(asio::as_tuple(asio::use_awaitable));
  }

  struct SnapshotGateGuard {
    std::shared_ptr<MasterServer> self;
    std::string path;
    std::shared_ptr<SyncChannel> ch;
    ~SnapshotGateGuard() {
      self->in_flight_snapshots_.erase(path);
      ch->close();
    }
  };

  auto gate_ch = std::make_shared<SyncChannel>(ex, 0);
  in_flight_snapshots_[gate_path] = gate_ch;
  SnapshotGateGuard gate_guard{shared_from_this(), gate_path, gate_ch};

  // Revoke any active leases on source chunks and bump chunk_version_
  // before duplicating metadata, so cached-lease writers are fenced.
  auto revoke_res = co_await asio::co_spawn(
      thread_pool_,
      [self = shared_from_this(), src_path = request.src_path()]()
          -> asio::awaitable<
              std::expected<std::vector<MasterState::RevokeLeaseReturn>,
                            gfs_master::MasterStatus>> {
        co_return self->state_->RevokeLeasesForSnapshot(
            src_path, std::chrono::steady_clock::now());
      },
      asio::use_awaitable);

  if (!revoke_res) {
    reply.set_status(revoke_res.error());
    reply.set_error_message("Snapshot lease revocation failed");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  struct SyncGuard {
    std::shared_ptr<MasterServer> self;
    std::uint64_t chunk_handle;
    std::shared_ptr<SyncChannel> ch;
    ~SyncGuard() {
      self->in_flight_syncs_.erase(chunk_handle);
      ch->close();
    }
  };

  // Sync bumped chunk_version (is_primary=false) to all live replicas.
  for (const auto &revoked : *revoke_res) {
    while (true) {
      auto it = in_flight_syncs_.find(revoked.chunk_handle);
      if (it == in_flight_syncs_.end()) {
        break;
      }
      auto waiter = it->second;
      co_await waiter->async_receive(asio::as_tuple(asio::use_awaitable));
    }

    if (revoked.endpoints.empty()) {
      continue;
    }

    auto sync_ch = std::make_shared<SyncChannel>(ex, 0);
    in_flight_syncs_[revoked.chunk_handle] = sync_ch;
    SyncGuard guard{shared_from_this(), revoked.chunk_handle, sync_ch};

    using ResultChannel = asio::experimental::concurrent_channel<void(
        boost::system::error_code, std::pair<std::string, bool>)>;
    auto result_ch =
        std::make_shared<ResultChannel>(ex, revoked.endpoints.size());

    for (const std::string &ep : revoked.endpoints) {
      asio::co_spawn(
          ex,
          [self = shared_from_this(), ep, handle = revoked.chunk_handle,
           new_version = revoked.new_version,
           result_ch]() -> asio::awaitable<void> {
            gfs_chunkserver::ChunkserverService::Stub *stub =
                self->get_or_create_stub(ep);
            gfs_chunkserver::UpdateChunkVersionRequest ureq;
            ureq.set_chunk_handle(handle);
            ureq.set_new_version(new_version);
            ureq.set_create_if_missing(false);
            ureq.set_is_primary(false);
            ureq.set_lease_ttl_ms(0);

            auto ures = co_await self->fetch_update_version(ureq, stub);
            const bool ok =
                ures.has_value() &&
                ures->status() == gfs_chunkserver::MutationStatus::MUTATION_OK;
            result_ch->try_send(boost::system::error_code{},
                                std::make_pair(ep, ok));
          },
          asio::detached);
    }

    std::vector<std::string> failed_eps;
    for (std::size_t i = 0; i < revoked.endpoints.size(); ++i) {
      auto [ec, item] = co_await result_ch->async_receive(
          asio::as_tuple(asio::use_awaitable));
      if (!ec && !item.second) {
        failed_eps.push_back(std::move(item.first));
      }
    }

    if (!failed_eps.empty()) {
      co_await asio::co_spawn(
          thread_pool_,
          [self = shared_from_this(), handle = revoked.chunk_handle,
           failed = std::move(failed_eps)]() -> asio::awaitable<void> {
            for (const std::string &ep : failed) {
              self->state_->RemoveReplicaByEndpoint(handle, ep);
            }
            co_return;
          },
          asio::use_awaitable);
    }
  }

  // Step 3: Duplicate namespace metadata and bump ref_count_.
  auto res = co_await asio::co_spawn(
      thread_pool_,
      [self = shared_from_this(), src_path = request.src_path(),
       dst_path = request.dst_path()]()
          -> asio::awaitable<std::expected<void, gfs_master::MasterStatus>> {
        co_return self->state_->Snapshot(src_path, dst_path);
      },
      asio::use_awaitable);

  if (!res) {
    reply.set_status(res.error());
    reply.set_error_message("Snapshot failed");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  reply.set_status(gfs_master::MasterStatus::MASTER_OK);
  std::cout << "[Master] Snapshot src=" << request.src_path()
            << " dst=" << request.dst_path() << " -> MASTER_OK\n";
  co_await rpc.finish(reply, grpc::Status::OK);
}

auto MasterServer::handle_get_file_chunks(
    GetFileChunksRPC &rpc, gfs_master::GetFileChunksRequest &request)
    -> asio::awaitable<void> {
  auto reply = state_->GetFileChunks(request);
  std::cout << "[Master] GetFileChunks path=" << request.path()
            << " start=" << request.start_chunk_index()
            << " count=" << request.count() << " -> returned "
            << reply.chunks_size() << " chunk(s)\n";
  co_await rpc.finish(reply, grpc::Status::OK);
}

auto MasterServer::handle_heart_beat(HeartbeatRPC &rpc,
                                     gfs_master::HeartbeatRequest &request)
    -> asio::awaitable<void> {
  auto reply = co_await asio::co_spawn(
      thread_pool_,
      [self = shared_from_this(),
       req = request]() -> asio::awaitable<gfs_master::HeartbeatReply> {
        co_return self->state_->ProcessHeartbeat(
            req, std::chrono::steady_clock::now());
      },
      asio::use_awaitable);
  co_await rpc.finish(reply, grpc::Status::OK);
}

auto MasterServer::get_or_create_stub(const std::string &endpoint)
    -> gfs_chunkserver::ChunkserverService::Stub * {
  auto it = stub_cache_.find(endpoint);
  if (it == stub_cache_.end()) {
    auto channel =
        grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
    auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);
    auto [inserted, _] = stub_cache_.emplace(endpoint, std::move(stub));
    return inserted->second.get();
  }
  return it->second.get();
}

auto MasterServer::sync_version_to_replicas(
    const gfs_master::GetWriteLeaseReply &reply, bool create_if_missing)
    -> asio::awaitable<std::optional<SyncSummary>> {
  std::vector<std::string> targets;
  targets.reserve(1 +
                  static_cast<std::size_t>(reply.secondary_endpoint_size()));
  targets.push_back(reply.primary_endpoint());
  targets.insert(targets.end(), reply.secondary_endpoint().begin(),
                 reply.secondary_endpoint().end());

  // {endpoint, is_primary, ok}
  using ResultChannel = asio::experimental::concurrent_channel<void(
      boost::system::error_code, std::tuple<std::string, bool, bool>)>;

  auto ex = co_await asio::this_coro::executor;
  auto result_channel = std::make_shared<ResultChannel>(ex, targets.size());

  const std::uint64_t chunk_handle = reply.chunk_handle();
  const std::uint64_t chunk_version = reply.chunk_version();
  const std::string primary_ep = reply.primary_endpoint();
  const std::int64_t lease_ttl_ms = reply.lease_ttl_ms();

  for (const std::string &target : targets) {
    asio::co_spawn(
        ex,
        [self = shared_from_this(), target, chunk_handle, chunk_version,
         primary_ep, lease_ttl_ms, create_if_missing,
         result_channel]() -> asio::awaitable<void> {
          gfs_chunkserver::ChunkserverService::Stub *stub =
              self->get_or_create_stub(target);

          const bool is_primary = (target == primary_ep);

          gfs_chunkserver::UpdateChunkVersionRequest request;
          request.set_chunk_handle(chunk_handle);
          request.set_new_version(chunk_version);
          request.set_create_if_missing(create_if_missing);
          request.set_is_primary(is_primary);
          request.set_lease_ttl_ms(is_primary ? lease_ttl_ms : 0);

          auto res = co_await self->fetch_update_version(request, stub);
          const bool ok =
              res.has_value() &&
              res->status() == gfs_chunkserver::MutationStatus::MUTATION_OK;

          result_channel->try_send(boost::system::error_code{},
                                   std::make_tuple(target, is_primary, ok));
        },
        asio::detached);
  }

  SyncSummary summary;
  for (std::size_t i = 0; i < targets.size(); i++) {
    auto [ec, res] = co_await result_channel->async_receive(
        asio::as_tuple(asio::use_awaitable));
    if (ec) {
      co_return std::nullopt;
    }

    const auto &[endpoint, is_primary, ok] = res;
    if (is_primary) {
      summary.is_primary_ok = ok;
    } else if (ok) {
      summary.healthy_secondaries.push_back(endpoint);
    } else {
      summary.failed_secondaries.push_back(endpoint);
    }
  }

  co_return summary;
}

auto MasterServer::copy_chunk_on_replicas(
    const MasterState::PrepareWriteLeaseResult &result)
    -> asio::awaitable<std::optional<SyncSummary>> {
  std::vector<std::string> targets;
  targets.reserve(1 + result.secondary_endpoints.size());
  targets.push_back(result.primary_endpoint);
  targets.insert(targets.end(), result.secondary_endpoints.begin(),
                 result.secondary_endpoints.end());

  auto ex = co_await asio::this_coro::executor;
  // {endpoint, is_primary, ok}
  using ResultChannel = asio::experimental::concurrent_channel<void(
      boost::system::error_code, std::tuple<std::string, bool, bool>)>;
  auto result_channel = std::make_shared<ResultChannel>(ex, targets.size());

  const std::uint64_t src_handle = result.src_handle;
  const std::uint64_t src_version = result.src_version;
  const std::uint64_t dst_handle = result.dst_handle;
  const std::uint64_t dst_version = result.dst_version;
  const std::string primary_ep = result.primary_endpoint;
  const std::int64_t lease_ttl_ms = result.lease_ttl_ms;

  for (const std::string &target : targets) {
    asio::co_spawn(
        ex,
        [self = shared_from_this(), target, src_handle, src_version, dst_handle,
         dst_version, primary_ep, lease_ttl_ms,
         result_channel]() -> asio::awaitable<void> {
          gfs_chunkserver::ChunkserverService::Stub *stub =
              self->get_or_create_stub(target);

          const bool is_primary = (target == primary_ep);

          gfs_chunkserver::CopyChunkLocalRequest creq;
          creq.set_src_handle(src_handle);
          creq.set_src_version(src_version);
          creq.set_dst_handle(dst_handle);
          creq.set_dst_version(dst_version);
          creq.set_is_primary(is_primary);
          creq.set_lease_ttl_ms(is_primary ? lease_ttl_ms : 0);

          auto cres = co_await self->fetch_copy_chunk_local(creq, stub);
          const bool ok =
              cres.has_value() &&
              cres->status() == gfs_chunkserver::MutationStatus::MUTATION_OK;

          result_channel->try_send(boost::system::error_code{},
                                   std::make_tuple(target, is_primary, ok));
        },
        asio::detached);
  }

  SyncSummary summary;
  for (std::size_t i = 0; i < targets.size(); i++) {
    auto [ec, res] = co_await result_channel->async_receive(
        asio::as_tuple(asio::use_awaitable));
    if (ec) {
      co_return std::nullopt;
    }

    const auto &[endpoint, is_primary, ok] = res;
    if (is_primary) {
      summary.is_primary_ok = ok;
    } else if (ok) {
      summary.healthy_secondaries.push_back(endpoint);
    } else {
      summary.failed_secondaries.push_back(endpoint);
    }
  }

  co_return summary;
}

auto MasterServer::fetch_update_version(
    gfs_chunkserver::UpdateChunkVersionRequest &request,
    gfs_chunkserver::ChunkserverService::Stub *stub)
    -> asio::awaitable<
        std::expected<gfs_chunkserver::UpdateChunkVersionReply, grpc::Status>> {

  using RPC = agrpc::ClientRPC<&gfs_chunkserver::ChunkserverService::Stub::
                                   PrepareAsyncUpdateChunkVersion>;
  grpc::ClientContext client_context;
  client_context.set_deadline(std::chrono::system_clock::now() +
                              std::chrono::seconds(2));

  gfs_chunkserver::UpdateChunkVersionReply reply;
  grpc::Status status = co_await RPC::request(*control_grpc_context_, *stub,
                                              client_context, request, reply);

  if (!status.ok()) {
    co_return std::unexpected(status);
  }

  co_return reply;
}

auto MasterServer::fetch_copy_chunk_local(
    gfs_chunkserver::CopyChunkLocalRequest &request,
    gfs_chunkserver::ChunkserverService::Stub *stub)
    -> asio::awaitable<
        std::expected<gfs_chunkserver::CopyChunkLocalReply, grpc::Status>> {
  using RPC = agrpc::ClientRPC<&gfs_chunkserver::ChunkserverService::Stub::
                                   PrepareAsyncCopyChunkLocal>;
  grpc::ClientContext client_context;
  client_context.set_deadline(std::chrono::system_clock::now() +
                              std::chrono::seconds(10));

  gfs_chunkserver::CopyChunkLocalReply reply;
  grpc::Status status = co_await RPC::request(*control_grpc_context_, *stub,
                                              client_context, request, reply);

  if (!status.ok()) {
    co_return std::unexpected(status);
  }

  co_return reply;
}

auto MasterServer::handle_get_write_lease(
    GetWriteLeaseRPC &rpc, gfs_master::GetWriteLeaseRequest &request)
    -> asio::awaitable<void> {
  const std::string gate_path = normalize_gate_path(request.path());

  while (true) {
    // Wait (non-blocking) if a Snapshot is currently in progress covering this
    // path, so we never grant a lease between lease revocation and ref_count
    // increment.
    std::shared_ptr<SyncChannel> snap_waiter;
    for (const auto &[active_path, ch] : in_flight_snapshots_) {
      if (gate_paths_overlap(gate_path, active_path)) {
        snap_waiter = ch;
        break;
      }
    }
    if (snap_waiter) {
      co_await snap_waiter->async_receive(asio::as_tuple(asio::use_awaitable));
      continue;
    }

    auto res = co_await asio::co_spawn(
        thread_pool_,
        [self = shared_from_this(), req = request]()
            -> asio::awaitable<
                std::expected<MasterState::PrepareWriteLeaseResult,
                              gfs_master::GetWriteLeaseReply>> {
          co_return self->state_->PrepareWriteLease(
              req, std::chrono::steady_clock::now());
        },
        asio::use_awaitable);

    if (!res) {
      co_await rpc.finish(res.error(), grpc::Status::OK);
      co_return;
    }

    MasterState::PrepareWriteLeaseResult &result = res.value();

    // RAII guard ensures handle is erased and all waiters are woken on exit.
    struct SyncGuard {
      std::shared_ptr<MasterServer> self;
      std::uint64_t chunk_handle;
      std::shared_ptr<SyncChannel> ch;
      ~SyncGuard() {
        self->in_flight_syncs_.erase(chunk_handle);
        ch->close();
      }
    };

    // Copy-on-Write path: chunk is shared by a snapshot (ref_count_ > 1).
    if (result.needs_cow) {
      const std::uint64_t src_handle = result.src_handle;
      if (auto it = in_flight_syncs_.find(src_handle);
          it != in_flight_syncs_.end()) {
        auto waiter = it->second;
        co_await waiter->async_receive(asio::as_tuple(asio::use_awaitable));
        continue;
      }

      auto ex = co_await asio::this_coro::executor;
      auto ch = std::make_shared<SyncChannel>(ex, 0);
      in_flight_syncs_[src_handle] = ch;
      SyncGuard guard{shared_from_this(), src_handle, ch};

      std::cout << "[Master] CoW clone path=" << request.path()
                << " chunk_idx=" << request.chunk_index()
                << " src=" << src_handle << "(v=" << result.src_version
                << ") -> dst=" << result.dst_handle
                << "(v=" << result.dst_version
                << ") primary=" << result.primary_endpoint
                << " replicas=" << (1 + result.secondary_endpoints.size())
                << "\n";

      auto copy_summary = co_await copy_chunk_on_replicas(result);
      if (!copy_summary || !copy_summary->is_primary_ok) {
        gfs_master::GetWriteLeaseReply err_reply;
        err_reply.set_status(gfs_master::MasterStatus::MASTER_NO_CHUNKSERVERS);
        err_reply.set_error_message("CoW CopyChunkLocal failed on primary");
        co_await rpc.finish(err_reply, grpc::Status::OK);
        co_return;
      }

      std::vector<std::string> healthy_endpoints;
      healthy_endpoints.reserve(1 + copy_summary->healthy_secondaries.size());
      healthy_endpoints.push_back(result.primary_endpoint);
      healthy_endpoints.insert(healthy_endpoints.end(),
                               copy_summary->healthy_secondaries.begin(),
                               copy_summary->healthy_secondaries.end());

      MasterState::CowCommitRequest commit_req{
          .path = request.path(),
          .chunk_index = request.chunk_index(),
          .old_handle = src_handle,
          .new_handle = result.dst_handle,
          .dst_version = result.dst_version,
          .primary_endpoint = result.primary_endpoint,
          .healthy_endpoints = std::move(healthy_endpoints)};

      auto commit_res = co_await asio::co_spawn(
          thread_pool_,
          [self = shared_from_this(), req = std::move(commit_req)]()
              -> asio::awaitable<std::expected<gfs_master::GetWriteLeaseReply,
                                               gfs_master::MasterStatus>> {
            co_return self->state_->CommitCowChunk(
                req, std::chrono::steady_clock::now());
          },
          asio::use_awaitable);

      if (!commit_res) {
        gfs_master::GetWriteLeaseReply err_reply;
        err_reply.set_status(commit_res.error());
        err_reply.set_error_message("CommitCowChunk failed");
        co_await rpc.finish(err_reply, grpc::Status::OK);
        co_return;
      }

      std::cout << "[Master] CoW commit OK path=" << request.path()
                << " chunk_idx=" << request.chunk_index()
                << " dst=" << commit_res->chunk_handle()
                << " v=" << commit_res->chunk_version()
                << " primary=" << commit_res->primary_endpoint()
                << " healthy_secondaries="
                << commit_res->secondary_endpoint_size() << "\n";
      co_await rpc.finish(*commit_res, grpc::Status::OK);
      co_return;
    }

    const std::uint64_t handle = result.reply.chunk_handle();

    // Wait for any in-flight UpdateChunkVersion fan-out on this chunk, then
    // re-run PrepareWriteLease.
    if (auto it = in_flight_syncs_.find(handle); it != in_flight_syncs_.end()) {
      auto waiter = it->second;
      co_await waiter->async_receive(asio::as_tuple(asio::use_awaitable));
      continue;
    }

    // Lease is active and already synced to replicas.
    if (!result.needs_version_sync) {
      std::cout << "[Master] GetWriteLease path=" << request.path()
                << " chunk_idx=" << request.chunk_index()
                << " -> handle=" << handle
                << " v=" << result.reply.chunk_version()
                << " primary=" << result.reply.primary_endpoint()
                << " (reusing active lease)\n";
      co_await rpc.finish(result.reply, grpc::Status::OK);
      co_return;
    }

    std::cout << "[Master] Step 1-2: GetWriteLease path=" << request.path()
              << " chunk_idx=" << request.chunk_index()
              << " -> handle=" << handle
              << " v=" << result.reply.chunk_version()
              << " primary=" << result.reply.primary_endpoint()
              << " secondaries=" << result.reply.secondary_endpoint_size()
              << " new_chunk="
              << (result.chunk_newly_allocated ? "true" : "false")
              << " -> syncing version to replicas\n";

    auto ex = co_await asio::this_coro::executor;
    auto ch = std::make_shared<SyncChannel>(ex, 0);
    in_flight_syncs_[handle] = ch;
    SyncGuard guard{shared_from_this(), handle, ch};

    std::optional<SyncSummary> sync = co_await sync_version_to_replicas(
        result.reply, result.chunk_newly_allocated);

    if (!sync || !sync->is_primary_ok) {
      co_await asio::co_spawn(
          thread_pool_,
          [self = shared_from_this(), handle,
           primary_ep = result.reply.primary_endpoint(),
           version = result.reply.chunk_version()]() -> asio::awaitable<void> {
            (void)self->state_->ClearLeaseIfMatch(handle, primary_ep, version);
            co_return;
          },
          asio::use_awaitable);

      gfs_master::GetWriteLeaseReply reply_err;
      reply_err.set_status(
          sync ? gfs_master::MasterStatus::MASTER_NO_CHUNKSERVERS
               : gfs_master::MasterStatus::MASTER_INTERNAL_ERROR);
      reply_err.set_error_message("error in updating chunk version");
      co_await rpc.finish(reply_err, grpc::Status::OK);
      co_return;
    }

    if (!sync->failed_secondaries.empty()) {
      co_await asio::co_spawn(
          thread_pool_,
          [self = shared_from_this(), handle,
           failed = sync->failed_secondaries]() -> asio::awaitable<void> {
            for (const std::string &ep : failed) {
              self->state_->RemoveReplicaByEndpoint(handle, ep);
            }
            co_return;
          },
          asio::use_awaitable);
    }

    result.reply.mutable_secondary_endpoint()->Clear();
    for (const std::string &ep : sync->healthy_secondaries) {
      result.reply.add_secondary_endpoint(ep);
    }
    std::cout << "[Master] GetWriteLease synced handle=" << handle
              << " v=" << result.reply.chunk_version()
              << " healthy_secondaries=" << sync->healthy_secondaries.size()
              << " failed=" << sync->failed_secondaries.size() << "\n";
    co_await rpc.finish(result.reply, grpc::Status::OK);
    co_return;
  }
}

} // namespace gfs
