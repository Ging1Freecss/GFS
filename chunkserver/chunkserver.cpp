#include "chunkserver.hpp"
#include "helper.hpp"

#include <agrpc/register_awaitable_rpc_handler.hpp>
#include <agrpc/run.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/strand.hpp>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <memory>
#include <stdexcept>
#include <string>

namespace gfs {

Chunkserver::Chunkserver(Passkey, std::string server_id, std::string rack_id,
                         std::filesystem::path data_dir, std::string host,
                         std::string master_endpoint, GfsConfig config,
                         std::size_t num_threads, bool register_signals)
    : server_id_(std::move(server_id)), rack_id_(std::move(rack_id)),
      data_dir_(std::move(data_dir)), host_(std::move(host)),
      master_endpoint_(std::move(master_endpoint)), config_(std::move(config)),
      register_signals_(register_signals),
      mutation_cache_(MutationDataCache::create(config_)),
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

  agrpc::register_awaitable_rpc_handler<PushDataRPC>(
      *data_grpc_context_, chunkserver_service_,
      [self = shared_from_this()](PushDataRPC &rpc) -> asio::awaitable<void> {
        co_await self->handle_client_streaming_push_data(rpc);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<CommitWriteRPC>(
      *control_grpc_context_, chunkserver_service_,
      [self = shared_from_this()](CommitWriteRPC &rpc,
                                  gfs_chunkserver::CommitWriteRequest &request)
          -> asio::awaitable<void> {
        co_await self->handle_commit_write(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<CommitRecordAppendRPC>(
      *control_grpc_context_, chunkserver_service_,
      [self = shared_from_this()](
          CommitRecordAppendRPC &rpc,
          gfs_chunkserver::CommitRecordAppendRequest &request)
          -> asio::awaitable<void> {
        co_await self->handle_commit_record_append(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<ApplyMutationRPC>(
      *control_grpc_context_, chunkserver_service_,
      [self = shared_from_this()](
          ApplyMutationRPC &rpc, gfs_chunkserver::ApplyMutationRequest &request)
          -> asio::awaitable<void> {
        co_await self->handle_apply_mutation(rpc, request);
      },
      helper::RethrowFirstArg{});

  agrpc::register_awaitable_rpc_handler<ReadChunkRPC>(
      *data_grpc_context_, chunkserver_service_,
      [self = shared_from_this()](ReadChunkRPC &rpc,
                                  gfs_chunkserver::ReadChunkRequest &request)
          -> asio::awaitable<void> {
        co_await self->handle_read_chunk(rpc, request);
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

auto Chunkserver::get_or_create_data_stub(const std::string &endpoint)
    -> gfs_chunkserver::ChunkserverService::Stub * {
  auto it = data_stub_cache_.find(endpoint);
  if (it == data_stub_cache_.end()) {
    auto channel =
        grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
    auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);
    auto [inserted, _] = data_stub_cache_.emplace(endpoint, std::move(stub));
    return inserted->second.get();
  }
  return it->second.get();
}

auto Chunkserver::get_or_create_control_stub(const std::string &endpoint)
    -> gfs_chunkserver::ChunkserverService::Stub * {
  auto it = control_stub_cache_.find(endpoint);
  if (it == control_stub_cache_.end()) {
    auto channel =
        grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
    auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);
    auto [inserted, _] = control_stub_cache_.emplace(endpoint, std::move(stub));
    return inserted->second.get();
  }
  return it->second.get();
}

} // namespace gfs
