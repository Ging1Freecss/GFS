#include "chunkserver.hpp"
#include "common/status_mapping.hpp"
#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_chunkserver.pb.h"
#include "gfs_master.pb.h"
#include "helper.hpp"
#include "storage/error.hpp"
#include "storage/mutation_data_cache.hpp"

#include <agrpc/client_rpc.hpp>
#include <agrpc/detail/forward.hpp>
#include <agrpc/register_awaitable_rpc_handler.hpp>
#include <agrpc/run.hpp>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/dispatch.hpp>

#include <boost/asio/redirect_error.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/detail/error_code.hpp>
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
#include <variant>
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

  agrpc::register_awaitable_rpc_handler<ApplyMutationRPC>(
      *control_grpc_context_, chunkserver_service_,
      [self = shared_from_this()](
          ApplyMutationRPC &rpc, gfs_chunkserver::ApplyMutationRequest &request)
          -> asio::awaitable<void> {
        co_await self->handle_apply_mutation(rpc, request);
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

auto Chunkserver::handle_client_streaming_push_data(PushDataRPC &rpc)
    -> asio::awaitable<void> {
  co_await asio::this_coro::throw_if_cancelled(false);
  co_await asio::this_coro::reset_cancellation_state(
      asio::enable_total_cancellation());
  const auto &metadata = rpc.context().client_metadata();

  gfs_chunkserver::PushHeader header;
  if (auto it = metadata.find("x-gfs-push-header-bin"); it != metadata.end()) {
    if (!header.ParseFromArray(it->second.data(),
                               static_cast<int>(it->second.length()))) {
      co_await rpc.finish_with_error(
          grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                       "Failed to parse x-gfs-push-header-bin"));
      co_return;
    }
  } else {
    co_await rpc.finish_with_error(
        grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                     "Missing x-gfs-push-header-bin metadata"));
    co_return;
  }

  std::string data_id = header.data_id();
  std::uint64_t total_bytes = header.total_bytes();

  std::vector<std::string> forward_chain{header.forward_chain().begin(),
                                         header.forward_chain().end()};

  if (data_id.empty() || total_bytes == 0 ||
      total_bytes > config_.chunk_size_bytes_ ||
      total_bytes > config_.mutation_cache_max_bytes_) {
    co_await rpc.finish_with_error(
        grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                     "header meta data failed validation"));
    co_return;
  }

  std::string buffer;
  buffer.reserve(total_bytes);

  // last in the daisy chain
  if (forward_chain.empty()) {
    gfs_chunkserver::DataSlice slice;
    while (co_await rpc.read(slice)) {
      if (buffer.size() + slice.payload().size() > total_bytes) {
        co_await rpc.finish_with_error(
            grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                         "out of bound error , in total data provided"));
        co_return;
      }

      buffer.append(slice.payload());
    }

    if (rpc.is_done()) {
      co_await rpc.finish_with_error(grpc::Status(
          grpc::StatusCode::CANCELLED, "PushData stream cancelled by client"));
      co_return;
    }

    if (buffer.size() != total_bytes) {
      co_await rpc.finish_with_error(
          grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                       "PushData stream truncated before total_bytes"));
      co_return;
    }

    auto res = co_await asio::co_spawn(
        thread_pool_,
        [self = shared_from_this(), data_id, payload = std::move(buffer)]()
            -> asio::awaitable<std::expected<void, StorageError>> {
          co_return self->mutation_cache_->put(data_id, std::move(payload));
        },
        asio::use_awaitable);

    if (!res) {
      gfs_chunkserver::PushAck response;
      response.set_ok(false);
      response.set_error_message("error in inserting into mutation cache");
      co_await rpc.finish(response, grpc::Status::OK);
      co_return;
    }

    gfs_chunkserver::PushAck response;
    response.set_ok(true);

    co_await rpc.finish(response, grpc::Status::OK);
    co_return;
  } else {

    // somewhere inside the daisy chain
    // so we write to mutation cache and write to next chunkserver as well
    using SliceChannel = asio::experimental::concurrent_channel<void(
        boost::system::error_code, gfs_chunkserver::DataSlice)>;

    using DoneChannel = asio::experimental::concurrent_channel<void(
        boost::system::error_code, grpc::Status)>;

    auto ex = co_await boost::asio::this_coro::executor;
    auto slice_channel = std::make_shared<SliceChannel>(
        ex, 64); // 64 * 64 KB = 4 MB backpressure buffer
    auto done_channel = std::make_shared<DoneChannel>(ex, 1);

    auto fwd_channel = std::make_shared<asio::cancellation_signal>();

    const std::string next_hop = forward_chain[0];
    if (next_hop.empty() || next_hop == advertised_endpoint_) {
      co_await rpc.finish_with_error(
          grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                       "invalid next_hop in forward_chain"));
      co_return;
    }

    gfs_chunkserver::PushHeader out_header;
    out_header.set_data_id(data_id);
    out_header.set_total_bytes(total_bytes);
    for (std::size_t i = 1; i < forward_chain.size(); ++i) {
      out_header.add_forward_chain(forward_chain[i]);
    }

    // coroutine to write to next server
    asio::co_spawn(
        ex,
        [next_hop, out_header = std::move(out_header), done_channel,
         slice_channel, grpc_context = data_grpc_context_.get(), fwd_channel,
         self = shared_from_this()]() -> asio::awaitable<void> {
          // disable throwing and let error just flow
          co_await asio::this_coro::throw_if_cancelled(false);
          co_await asio::this_coro::reset_cancellation_state(
              asio::enable_total_cancellation());

          ClientStreamingPushDataRPC out_rpc{*grpc_context};

          out_rpc.context().AddMetadata("x-gfs-push-header-bin",
                                        out_header.SerializeAsString());
          out_rpc.context().set_deadline(std::chrono::system_clock::now() +
                                         std::chrono::seconds(60));

          gfs_chunkserver::ChunkserverService::Stub *stub =
              self->get_or_create_data_stub(next_hop);

          gfs_chunkserver::PushAck response;
          bool start_ok = co_await out_rpc.start(*stub, response);

          if (!start_ok) {
            co_await asio::this_coro::reset_cancellation_state(
                asio::disable_cancellation());
            slice_channel->close();
            grpc::Status status = co_await out_rpc.finish();
            if (status.ok()) {
              status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                                    "failed to start downstream PushData RPC");
            }
            co_await done_channel->async_send(
                boost::system::error_code{}, std::move(status),
                asio::as_tuple(asio::use_awaitable));
            done_channel->close();
            co_return;
          }

          bool error_happen = false;

          // send data to next chunkserver
          while (true) {
            auto [ec, payload] = co_await slice_channel->async_receive(
                asio::as_tuple(boost::asio::use_awaitable));

            if (ec) {
              if (ec == boost::asio::experimental::error::channel_closed) {
                break; // EOF
              }

              out_rpc.cancel();
              error_happen = true;
              break;
            }
            bool ok = co_await out_rpc.write(payload);

            if (!ok) {
              slice_channel->close();
              error_happen = true;
              break;
            }
          }

          co_await asio::this_coro::reset_cancellation_state(
              asio::disable_cancellation());

          grpc::Status status = co_await out_rpc.finish();
          if (status.ok() && !error_happen && !response.ok()) {
            status = grpc::Status(grpc::StatusCode::ABORTED,
                                  response.error_message().empty()
                                      ? "downstream PushAck returned ok=false"
                                      : response.error_message());
          }

          if (error_happen) {
            slice_channel->close();
          }
          co_await done_channel->async_send(
              boost::system::error_code{}, std::move(status),
              asio::as_tuple(asio::use_awaitable));

          done_channel->close();
        },
        asio::bind_cancellation_slot(
            fwd_channel->slot(),
            [done_channel, slice_channel, fwd_channel](std::exception_ptr ep) {
              if (ep) {
                slice_channel->close();
                done_channel->try_send(boost::system::error_code{},
                                       grpc::Status::CANCELLED);
                done_channel->close();
              }
            }));

    gfs_chunkserver::DataSlice slice;
    bool error_in_sending = false;
    bool overflow = false;

    while (co_await rpc.read(slice)) {
      if (buffer.size() + slice.payload().size() > total_bytes) {
        overflow = true;
        break;
      }

      buffer.append(slice.payload());

      auto [send_ec] = co_await slice_channel->async_send(
          boost::system::error_code{}, std::move(slice),
          asio::as_tuple(asio::use_awaitable));
      if (send_ec) {
        error_in_sending = true;
        break;
      }
    }

    const bool upstream_cancelled = rpc.is_done();

    // other than buffer.size() != total_bytes, rest are for making sure
    // we don't misdiagnose

    const bool truncated =
        (!error_in_sending && !overflow && !upstream_cancelled &&
         buffer.size() != total_bytes);

    if (overflow || upstream_cancelled || truncated) {
      fwd_channel->emit(asio::cancellation_type::terminal);
      slice_channel->cancel();
      slice_channel->close();
      co_await done_channel->async_receive(asio::as_tuple(asio::use_awaitable));

      if (overflow) {
        co_await rpc.finish_with_error(
            grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                         "out of bound error , in total data provided"));
      } else if (upstream_cancelled) {
        co_await rpc.finish_with_error(
            grpc::Status(grpc::StatusCode::CANCELLED,
                         "PushData stream cancelled by client"));
      } else {
        co_await rpc.finish_with_error(
            grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                         "PushData stream truncated before total_bytes"));
      }
      co_return;
    }

    slice_channel->close();
    auto [ec, status] = co_await done_channel->async_receive(
        asio::as_tuple(asio::use_awaitable));

    if (ec || error_in_sending || !status.ok()) {
      gfs_chunkserver::PushAck response;
      response.set_ok(false);
      response.set_error_message(status.ok()
                                     ? "error sending to other chunk server"
                                     : status.error_message());
      co_await rpc.finish(response, grpc::Status::OK);
      co_return;
    }

    auto res = co_await asio::co_spawn(
        thread_pool_,
        [self = shared_from_this(), data_id, payload = std::move(buffer)]()
            -> asio::awaitable<std::expected<void, StorageError>> {
          co_return self->mutation_cache_->put(data_id, std::move(payload));
        },
        asio::use_awaitable);

    if (!res) {
      gfs_chunkserver::PushAck response;
      response.set_ok(false);
      response.set_error_message("error in inserting into mutation cache");
      co_await rpc.finish(response, grpc::Status::OK);
      co_return;
    }

    gfs_chunkserver::PushAck response;
    response.set_ok(true);
    co_await rpc.finish(response, grpc::Status::OK);
    co_return;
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

auto Chunkserver::handle_commit_write(
    CommitWriteRPC &rpc, gfs_chunkserver::CommitWriteRequest &request)
    -> asio::awaitable<void> {

  gfs_chunkserver::CommitWriteReply reply;

  if (request.length() == 0 || request.offset() > config_.chunk_size_bytes_ ||
      request.length() > config_.chunk_size_bytes_ - request.offset()) {
    reply.set_status(gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);
    reply.set_error_message("write range out of chunk bounds");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  auto it = active_leases_.find(request.chunk_handle());
  const auto now = std::chrono::steady_clock::now();

  if (it == active_leases_.end() || now >= it->second.local_expiry) {
    if (it != active_leases_.end()) {
      active_leases_.erase(it);
    }
    gfs_chunkserver::CommitWriteReply reply;
    reply.set_status(gfs_chunkserver::MutationStatus::NOT_LEASE_HOLDER);
    reply.set_error_message("server does not hold an active lease for chunk");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  if (it->second.version != request.chunk_version()) {
    gfs_chunkserver::CommitWriteReply reply;
    reply.set_status(gfs_chunkserver::MutationStatus::STALE_VERSION);
    reply.set_error_message("chunk version mismatch");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  // important to get mutation cache before modifying serial number
  auto res_buf_ptr = mutation_cache_->get(request.data_id());

  if (!res_buf_ptr) {
    gfs_chunkserver::CommitWriteReply reply;
    reply.set_status(gfs_chunkserver::MutationStatus::BUFFER_EXPIRED);
    reply.set_error_message("no chunk found in mutation cache");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  std::shared_ptr<const MutationDataCache::Entry> buf_ptr = res_buf_ptr.value();

  if (buf_ptr->data_.size() != request.length()) {
    reply.set_status(gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);
    reply.set_error_message("request length does not match cached payload");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  auto &state_ptr = chunk_states_[request.chunk_handle()];
  /*
    we create PrimaryMutationstatus, when there is none,
    also if chunk_states_ holds SecondaryStatus or Chunk version mismatch
    note : despite chunk version mismatch we dont throw error as
    we already check active lease, so we assume client has sent wrong chunk
    version
  */
  if (!state_ptr ||
      !std::holds_alternative<PrimaryMutationstatus>(*state_ptr) ||
      std::get<PrimaryMutationstatus>(*state_ptr).chunk_version !=
          request.chunk_version()) {
    state_ptr = std::make_shared<ChunkMutationState>(
        PrimaryMutationstatus{request.chunk_version()});
  }

  auto &primary = std::get<PrimaryMutationstatus>(*state_ptr);
  const std::uint64_t serial_num = primary.next_serial++;

  // very important to extend lease for the chunk
  active_leases_[request.chunk_handle()].dirty_since_last_hb = true;

  using ResultChannel = boost::asio::experimental::concurrent_channel<void(
      boost::system::error_code, gfs_chunkserver::ApplyMutationReply)>;

  std::uint64_t num_secondaries = request.secondary_endpoints_size();
  std::uint64_t channel_size = num_secondaries + 1;
  auto ex = co_await asio::this_coro::executor;
  auto channel = std::make_shared<ResultChannel>(ex, channel_size);

  for (std::uint64_t i = 0; i < num_secondaries; i++) {
    asio::co_spawn(
        ex,
        [self = shared_from_this(), handle = request.chunk_handle(),
         version = request.chunk_version(), offset = request.offset(),
         length = request.length(), channel, serial_num,
         data_id = request.data_id(),
         endpoint = request.secondary_endpoints(
             static_cast<int>(i))]() -> asio::awaitable<void> {
          gfs_chunkserver::ApplyMutationRequest req;
          req.set_data_id(data_id);
          req.set_chunk_handle(handle);
          req.set_chunk_version(version);
          req.set_serial_number(serial_num);
          req.set_op_type(gfs_chunkserver::MutationOpType::OP_WRITE);
          req.set_length(length);
          req.set_offset(offset);

          gfs_chunkserver::ApplyMutationReply reply =
              co_await self->poll_apply_mutation(req, endpoint);

          co_await channel->async_send(boost::system::error_code{},
                                       std::move(reply));
        },
        asio::detached);
  }

  asio::co_spawn(
      store_strand_,
      [self = shared_from_this(), handle = request.chunk_handle(),
       version = request.chunk_version(), offset = request.offset(), channel,
       buf_ptr]() -> asio::awaitable<void> {
        auto res_write = self->chunk_store_.write_at(handle, version, offset,
                                                     buf_ptr->data_);

        if (!res_write) {
          gfs_chunkserver::ApplyMutationReply reply;
          reply.set_error_message(std::string{to_string(res_write.error())});
          reply.set_status(to_mutation_status(res_write.error()));
          co_await channel->async_send(boost::system::error_code{},
                                       std::move(reply));
          co_return;
        }

        gfs_chunkserver::ApplyMutationReply reply;

        reply.set_status(gfs_chunkserver::MutationStatus::MUTATION_OK);
        co_await channel->async_send(boost::system::error_code{},
                                     std::move(reply));
        co_return;
      },
      asio::detached);

  // drain from channel to get final result
  gfs_chunkserver::MutationStatus final_status =
      gfs_chunkserver::MutationStatus::MUTATION_OK;
  std::string final_error;

  for (std::uint64_t i = 0; i < channel_size; i++) {
    auto [ec, r] =
        co_await channel->async_receive(asio::as_tuple(asio::use_awaitable));

    if (final_status == gfs_chunkserver::MutationStatus::MUTATION_OK) {
      if (ec) {
        final_status = gfs_chunkserver::MutationStatus::REPLICA_FAILED;
        final_error = "result channel error";
      } else if (r.status() != gfs_chunkserver::MutationStatus::MUTATION_OK) {
        final_status = r.status();
        final_error = r.error_message();
      }
    }
  }

  reply.set_status(final_status);
  if (!final_error.empty()) {
    reply.set_error_message(std::move(final_error));
  }
  co_await rpc.finish(reply, grpc::Status::OK);
}

auto Chunkserver::handle_apply_mutation(
    ApplyMutationRPC &rpc, gfs_chunkserver::ApplyMutationRequest &req)
    -> asio::awaitable<void> {}
} // namespace gfs
