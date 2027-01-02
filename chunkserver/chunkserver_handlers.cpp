#include "chunkserver.hpp"
#include "common/status_mapping.hpp"
#include "gfs_chunkserver.pb.h"
#include "storage/error.hpp"
#include "storage/mutation_data_cache.hpp"

#include <agrpc/client_rpc.hpp>
#include <agrpc/server_rpc.hpp>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>
#include <boost/asio/experimental/channel_error.hpp>
#include <boost/asio/experimental/concurrent_channel.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/detail/error_code.hpp>
#include <chrono>
#include <expected>
#include <grpcpp/support/status.h>
#include <iostream>
#include <memory>
#include <string>
#include <variant>
#include <vector>

namespace gfs {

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

  // Reset per-chunk mutation state when the role or chunk_version changes.
  // Failing and clearing pending waiters unblocks any old-version RPCs
  // immediately.
  auto fail_pending = [](ChunkMutationState &state) {
    if (auto *sec = std::get_if<SecondaryMutationStatus>(&state);
        sec != nullptr) {
      for (auto &[_, pm] : sec->pending) {
        pm.done_ch->try_send(boost::system::error_code{},
                             gfs_chunkserver::MutationStatus::STALE_VERSION);
        pm.done_ch->close();
      }
      sec->pending.clear();
    }
  };

  auto &state_ptr = chunk_states_[chunk_handle];
  if (!state_ptr) {
    if (is_primary) {
      state_ptr = std::make_shared<ChunkMutationState>(
          PrimaryMutationstatus{chunk_version});
    } else {
      state_ptr = std::make_shared<ChunkMutationState>(
          SecondaryMutationStatus{chunk_version});
    }
  } else if (is_primary) {
    if (!std::holds_alternative<PrimaryMutationstatus>(*state_ptr) ||
        std::get<PrimaryMutationstatus>(*state_ptr).chunk_version !=
            chunk_version) {
      fail_pending(*state_ptr);
      state_ptr = std::make_shared<ChunkMutationState>(
          PrimaryMutationstatus{chunk_version});
    }
  } else {
    if (!std::holds_alternative<SecondaryMutationStatus>(*state_ptr) ||
        std::get<SecondaryMutationStatus>(*state_ptr).chunk_version !=
            chunk_version) {
      fail_pending(*state_ptr);
      state_ptr = std::make_shared<ChunkMutationState>(
          SecondaryMutationStatus{chunk_version});
    }
  }

  gfs_chunkserver::UpdateChunkVersionReply reply;
  reply.set_status(gfs_chunkserver::MutationStatus::MUTATION_OK);
  std::cout << "[Chunk " << server_id_
            << "] UpdateChunkVersion handle=" << chunk_handle
            << " v=" << chunk_version
            << " role=" << (is_primary ? "PRIMARY" : "SECONDARY")
            << " create=" << (create_if_missing ? "true" : "false") << "\n";
  co_await rpc.finish(reply, grpc::Status::OK);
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
    std::cout << "[Chunk " << server_id_ << "] Step 3: PushData TAIL cached"
              << " data_id=" << data_id << " bytes=" << total_bytes << "\n";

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
                asio::as_tuple(asio::use_awaitable));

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
    std::cout << "[Chunk " << server_id_ << "] Step 3: PushData FWD->cached"
              << " data_id=" << data_id << " bytes=" << total_bytes
              << " next=" << next_hop << "\n";
    co_await rpc.finish(response, grpc::Status::OK);
    co_return;
  }
}

auto Chunkserver::handle_commit_record_append(
    CommitRecordAppendRPC &rpc,
    gfs_chunkserver::CommitRecordAppendRequest &request)
    -> asio::awaitable<void> {
  gfs_chunkserver::CommitRecordAppendReply reply;

  if (request.length() == 0 ||
      request.length() > config_.max_record_append_bytes_) {
    reply.set_status(gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);
    reply.set_error_message("record append length out of bounds");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  auto it = active_leases_.find(request.chunk_handle());
  const auto now = std::chrono::steady_clock::now();

  if (it == active_leases_.end() || now >= it->second.local_expiry) {
    if (it != active_leases_.end()) {
      active_leases_.erase(it);
    }

    reply.set_status(gfs_chunkserver::MutationStatus::NOT_LEASE_HOLDER);
    reply.set_error_message("server does not hold an active lease for chunk");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  if (it->second.version != request.chunk_version()) {
    reply.set_status(gfs_chunkserver::MutationStatus::STALE_VERSION);
    reply.set_error_message("chunk version mismatch");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  // important to get mutation cache before modifying serial number
  auto res_buf_ptr = mutation_cache_->get(request.data_id());

  if (!res_buf_ptr) {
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

  if (!state_ptr ||
      !std::holds_alternative<PrimaryMutationstatus>(*state_ptr) ||
      std::get<PrimaryMutationstatus>(*state_ptr).chunk_version !=
          request.chunk_version()) {
    state_ptr = std::make_shared<ChunkMutationState>(
        PrimaryMutationstatus{request.chunk_version()});
  }

  auto &primary = std::get<PrimaryMutationstatus>(*state_ptr);
  const std::uint64_t serial_num = primary.next_serial++;

  // Mark lease dirty so heartbeats extend it while appends are active.
  active_leases_[request.chunk_handle()].dirty_since_last_hb = true;

  gfs_chunkserver::CommitRecordAppendReply commit_reply =
      co_await asio::co_spawn(
          store_strand_,
          [self = shared_from_this(), chunk_handle = request.chunk_handle(),
           chunk_version = request.chunk_version(), buf_ptr]()
              -> asio::awaitable<gfs_chunkserver::CommitRecordAppendReply> {
            std::expected<std::uint64_t, StorageError> append_res =
                self->chunk_store_.append(chunk_handle, chunk_version,
                                          buf_ptr->data_);
            gfs_chunkserver::CommitRecordAppendReply local_reply;

            auto report_corrupt_if_needed = [&](StorageError err) {
              if (err == StorageError::ChecksumMismatch ||
                  err == StorageError::MetaCorrupted ||
                  err == StorageError::IoError) {
                gfs_master::ChunkReport report;
                report.set_chunk_handle(chunk_handle);
                report.set_chunk_version(chunk_version);
                report.set_chunk_size(0);
                report.set_is_corrupted(true);

                std::lock_guard<std::mutex> lk{self->pending_reports_mutex_};
                self->pending_chunk_reports_.push_back(std::move(report));
              }
            };

            if (!append_res) {
              if (append_res.error() == StorageError::ChunkFull) {
                if (auto padding_res = self->chunk_store_.pad_to_max(
                        chunk_handle, chunk_version);
                    padding_res) {
                  local_reply.set_status(
                      gfs_chunkserver::MutationStatus::CHUNK_FULL_RETRY_NEXT);
                } else {
                  report_corrupt_if_needed(padding_res.error());
                  local_reply.set_status(
                      to_mutation_status(padding_res.error()));
                  local_reply.set_error_message(
                      std::string{to_string(padding_res.error())});
                }
              } else {
                report_corrupt_if_needed(append_res.error());
                local_reply.set_status(to_mutation_status(append_res.error()));
                local_reply.set_error_message(
                    std::string{to_string(append_res.error())});
              }

              co_return local_reply;
            }
            local_reply.set_assigned_offset(append_res.value());
            local_reply.set_status(
                gfs_chunkserver::MutationStatus::MUTATION_OK);

            co_return local_reply;
          },
          asio::use_awaitable);

  if (commit_reply.status() != gfs_chunkserver::MutationStatus::MUTATION_OK &&
      commit_reply.status() !=
          gfs_chunkserver::MutationStatus::CHUNK_FULL_RETRY_NEXT) {
    active_leases_.erase(request.chunk_handle());
    co_await rpc.finish(commit_reply, grpc::Status::OK);
    co_return;
  }

  const bool is_pad = (commit_reply.status() ==
                       gfs_chunkserver::MutationStatus::CHUNK_FULL_RETRY_NEXT);
  const gfs_chunkserver::MutationOpType mutation_op =
      is_pad ? gfs_chunkserver::MutationOpType::OP_PAD_TO_MAX
             : gfs_chunkserver::MutationOpType::OP_APPEND_AT_OFFSET;

  const std::uint64_t offset = commit_reply.assigned_offset();
  gfs_chunkserver::MutationStatus final_status =
      gfs_chunkserver::MutationStatus::MUTATION_OK;
  std::string final_error;

  const std::uint64_t num_secondaries =
      static_cast<std::uint64_t>(request.secondary_endpoints_size());

  if (num_secondaries > 0) {
    using ResultChannel = boost::asio::experimental::concurrent_channel<void(
        boost::system::error_code, gfs_chunkserver::ApplyMutationReply)>;

    auto ex = co_await asio::this_coro::executor;
    auto channel = std::make_shared<ResultChannel>(ex, num_secondaries);

    for (std::uint64_t i = 0; i < num_secondaries; i++) {
      asio::co_spawn(
          ex,
          [self = shared_from_this(), handle = request.chunk_handle(),
           version = request.chunk_version(), offset, length = request.length(),
           channel, serial_num, data_id = request.data_id(),
           endpoint = request.secondary_endpoints(static_cast<int>(i)),
           mutation_op, is_pad]() -> asio::awaitable<void> {
            gfs_chunkserver::ApplyMutationRequest req;
            req.set_chunk_handle(handle);
            req.set_chunk_version(version);
            req.set_serial_number(serial_num);
            req.set_op_type(mutation_op);
            if (!is_pad) {
              req.set_data_id(data_id);
              req.set_offset(offset);
              req.set_length(length);
            }

            gfs_chunkserver::ApplyMutationReply sec_reply =
                co_await self->poll_apply_mutation(req, endpoint);

            co_await channel->async_send(boost::system::error_code{},
                                         std::move(sec_reply));
          },
          asio::detached);
    }

    for (std::uint64_t i = 0; i < num_secondaries; i++) {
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
  }

  if (is_pad) {
    reply.set_status(gfs_chunkserver::MutationStatus::CHUNK_FULL_RETRY_NEXT);
  } else {
    reply.set_status(final_status);
    if (final_status == gfs_chunkserver::MutationStatus::MUTATION_OK) {
      reply.set_assigned_offset(offset);
    } else if (!final_error.empty()) {
      reply.set_error_message(std::move(final_error));
    }
  }

  std::cout << "[Chunk " << server_id_
            << "] Step 7: CommitRecordAppend handle=" << request.chunk_handle()
            << " v=" << request.chunk_version() << " serial=" << serial_num
            << " off=" << offset << " -> FINAL="
            << gfs_chunkserver::MutationStatus_Name(reply.status()) << "\n";
  co_await rpc.finish(reply, grpc::Status::OK);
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
  std::cout << "[Chunk " << server_id_
            << "] Step 4-5: CommitWrite handle=" << request.chunk_handle()
            << " v=" << request.chunk_version() << " serial=" << serial_num
            << " off=" << request.offset() << " len=" << request.length()
            << " data_id=" << request.data_id() << " -> local + "
            << request.secondary_endpoints_size() << " secondaries\n";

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
          if (res_write.error() == StorageError::ChecksumMismatch ||
              res_write.error() == StorageError::MetaCorrupted ||
              res_write.error() == StorageError::IoError) {
            gfs_master::ChunkReport report;
            report.set_chunk_handle(handle);
            report.set_chunk_version(version);
            report.set_chunk_size(0);
            report.set_is_corrupted(true);

            std::lock_guard<std::mutex> lk{self->pending_reports_mutex_};
            self->pending_chunk_reports_.push_back(std::move(report));
          }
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
  std::cout << "[Chunk " << server_id_
            << "] Step 7: CommitWrite handle=" << request.chunk_handle()
            << " v=" << request.chunk_version() << " serial=" << serial_num
            << " -> FINAL="
            << gfs_chunkserver::MutationStatus_Name(final_status) << "\n";
  co_await rpc.finish(reply, grpc::Status::OK);
}

auto Chunkserver::drain_pending_mutations(std::uint64_t chunk_handle,
                                          std::uint64_t active_version)
    -> asio::awaitable<void> {
  while (true) {
    auto state_it = chunk_states_.find(chunk_handle);
    if (state_it == chunk_states_.end() ||
        !std::holds_alternative<SecondaryMutationStatus>(*state_it->second)) {
      co_return;
    }

    auto &secondary = std::get<SecondaryMutationStatus>(*state_it->second);
    if (secondary.chunk_version != active_version) {
      co_return;
    }

    auto pending_it = secondary.pending.find(secondary.expected_serial);
    if (pending_it == secondary.pending.end()) {
      secondary.is_draining = false;
      co_return;
    }

    PendingMutation pm = std::move(pending_it->second);
    secondary.pending.erase(pending_it);

    auto write_res = co_await asio::co_spawn(
        store_strand_,
        [self = shared_from_this(), chunk_handle, op_type = pm.op_type,
         version = pm.chunk_version, offset = pm.offset, buf = pm.cached_data]()
            -> asio::awaitable<std::expected<void, StorageError>> {
          switch (op_type) {

          case gfs_chunkserver::MutationOpType::OP_WRITE:
          case gfs_chunkserver::MutationOpType::OP_APPEND_AT_OFFSET:
            co_return self->chunk_store_.write_at(chunk_handle, version, offset,
                                                  buf->data_);

          case gfs_chunkserver::MutationOpType::OP_PAD_TO_MAX:
            co_return self->chunk_store_.pad_to_max(chunk_handle, version);
          default:
            co_return std::unexpected(StorageError::InvalidArgument);
          }
        },
        asio::use_awaitable);

    // Re-lookup after co_await: UpdateChunkVersion may have replaced the state.
    auto post_it = chunk_states_.find(chunk_handle);
    if (post_it != chunk_states_.end() &&
        std::holds_alternative<SecondaryMutationStatus>(*post_it->second)) {
      auto &post_sec = std::get<SecondaryMutationStatus>(*post_it->second);
      if (post_sec.chunk_version == active_version) {
        post_sec.expected_serial++;
      }
    }

    if (!write_res && (write_res.error() == StorageError::ChecksumMismatch ||
                       write_res.error() == StorageError::MetaCorrupted ||
                       write_res.error() == StorageError::IoError)) {
      gfs_master::ChunkReport report;
      report.set_chunk_handle(chunk_handle);
      report.set_chunk_version(pm.chunk_version);
      report.set_chunk_size(0);
      report.set_is_corrupted(true);

      std::lock_guard<std::mutex> lk{pending_reports_mutex_};
      pending_chunk_reports_.push_back(std::move(report));
    }

    const auto status = write_res ? gfs_chunkserver::MutationStatus::MUTATION_OK
                                  : to_mutation_status(write_res.error());
    std::cout << "[Chunk " << server_id_
              << "] Step 6: Drain apply handle=" << chunk_handle
              << " v=" << pm.chunk_version << " serial="
              << (post_it != chunk_states_.end() &&
                          std::holds_alternative<SecondaryMutationStatus>(
                              *post_it->second)
                      ? std::get<SecondaryMutationStatus>(*post_it->second)
                                .expected_serial -
                            1
                      : 0)
              << " off=" << pm.offset << " len=" << pm.length << " -> "
              << gfs_chunkserver::MutationStatus_Name(status) << "\n";
    pm.done_ch->try_send(boost::system::error_code{}, status);
    pm.done_ch->close();
  }
}

auto Chunkserver::handle_apply_mutation(
    ApplyMutationRPC &rpc, gfs_chunkserver::ApplyMutationRequest &req)
    -> asio::awaitable<void> {
  gfs_chunkserver::ApplyMutationReply reply;

  const auto op_type = req.op_type();
  const bool is_pad =
      (op_type == gfs_chunkserver::MutationOpType::OP_PAD_TO_MAX);

  if (op_type != gfs_chunkserver::MutationOpType::OP_WRITE &&
      op_type != gfs_chunkserver::MutationOpType::OP_APPEND_AT_OFFSET &&
      !is_pad) {
    reply.set_status(gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);
    reply.set_error_message("unsupported mutation op_type");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  if (!is_pad) {
    if (req.length() == 0 || req.offset() > config_.chunk_size_bytes_ ||
        req.length() > config_.chunk_size_bytes_ - req.offset()) {
      reply.set_status(gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);
      reply.set_error_message("offset or length out of chunk bounds");
      co_await rpc.finish(reply, grpc::Status::OK);
      co_return;
    }
    if (op_type == gfs_chunkserver::MutationOpType::OP_APPEND_AT_OFFSET &&
        req.length() > config_.max_record_append_bytes_) {
      reply.set_status(gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);
      reply.set_error_message("append length exceeds max_record_append_bytes");
      co_await rpc.finish(reply, grpc::Status::OK);
      co_return;
    }
  }

  const std::uint64_t handle = req.chunk_handle();
  const std::uint64_t version = req.chunk_version();
  const std::uint64_t serial = req.serial_number();

  std::shared_ptr<ChunkMutationState> &chunk_state_ptr = chunk_states_[handle];
  if (!chunk_state_ptr ||
      !std::holds_alternative<SecondaryMutationStatus>(*chunk_state_ptr)) {
    chunk_state_ptr =
        std::make_shared<ChunkMutationState>(SecondaryMutationStatus{version});
  } else if (std::get<SecondaryMutationStatus>(*chunk_state_ptr)
                 .chunk_version != version) {
    reply.set_status(gfs_chunkserver::MutationStatus::STALE_VERSION);
    reply.set_error_message("chunk version does not match");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  // Keep a local handle in case UpdateChunkVersion replaces
  // chunk_states_[handle] while we are suspended waiting on done_ch.
  std::shared_ptr<ChunkMutationState> state_snapshot = chunk_state_ptr;
  SecondaryMutationStatus &secondary =
      std::get<SecondaryMutationStatus>(*state_snapshot);

  // Duplicate checks MUST run before inserting into secondary.pending.
  if (serial < secondary.expected_serial) {
    reply.set_status(gfs_chunkserver::MutationStatus::MUTATION_OK);
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  if ((serial == secondary.expected_serial && secondary.is_draining) ||
      secondary.pending.contains(serial)) {
    reply.set_status(gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);
    reply.set_error_message("duplicate serial number");
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  std::shared_ptr<const MutationDataCache::Entry> buf_ptr;
  if (!is_pad) {
    auto res_buf_ptr = mutation_cache_->get(req.data_id());
    if (!res_buf_ptr) {
      reply.set_status(gfs_chunkserver::MutationStatus::BUFFER_EXPIRED);
      reply.set_error_message("buffer has expired in mutation cache");
      co_await rpc.finish(reply, grpc::Status::OK);
      co_return;
    }

    buf_ptr = res_buf_ptr.value();
    if (buf_ptr->data_.size() != req.length()) {
      reply.set_status(gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);
      reply.set_error_message("cached payload length does not match request");
      co_await rpc.finish(reply, grpc::Status::OK);
      co_return;
    }
  }

  auto ex = co_await asio::this_coro::executor;
  auto done_ch = std::make_shared<MutationDoneChannel>(ex, 1);

  secondary.pending.emplace(serial,
                            PendingMutation{.op_type = req.op_type(),
                                            .chunk_version = version,
                                            .offset = req.offset(),
                                            .length = req.length(),
                                            .cached_data = std::move(buf_ptr),
                                            .done_ch = done_ch});
  std::cout << "[Chunk " << server_id_ << "] Step 5: ApplyMutation queued"
            << " handle=" << handle << " v=" << version << " serial=" << serial
            << " expected=" << secondary.expected_serial
            << " pending_size=" << secondary.pending.size() << "\n";

  if (!secondary.is_draining && serial == secondary.expected_serial) {
    secondary.is_draining = true;
    asio::co_spawn(
        control_io_context_,
        [self = shared_from_this(), handle,
         version]() -> asio::awaitable<void> {
          co_await self->drain_pending_mutations(handle, version);
        },
        asio::detached);
  }

  using namespace asio::experimental::awaitable_operators;
  asio::steady_timer timer{ex};
  timer.expires_after(std::chrono::seconds(5));

  auto wait_result =
      co_await (done_ch->async_receive(asio::as_tuple(asio::use_awaitable)) ||
                timer.async_wait(asio::as_tuple(asio::use_awaitable)));

  if (wait_result.index() == 0) {
    auto [ec, status] = std::get<0>(wait_result);
    if (ec) {
      reply.set_status(gfs_chunkserver::MutationStatus::REPLICA_FAILED);
      reply.set_error_message("mutation completion channel closed");
    } else {
      reply.set_status(status);
      if (status != gfs_chunkserver::MutationStatus::MUTATION_OK) {
        reply.set_error_message("failed to apply mutation");
      }
    }
  } else {
    // Timer fired: only erase if still queued (not already popped & writing).
    auto &sec = std::get<SecondaryMutationStatus>(*state_snapshot);
    if (auto it = sec.pending.find(serial); it != sec.pending.end()) {
      sec.pending.erase(it);
      reply.set_status(gfs_chunkserver::MutationStatus::REPLICA_FAILED);
      reply.set_error_message("timed out waiting for prior serial number");
    } else {
      auto [ec, status] =
          co_await done_ch->async_receive(asio::as_tuple(asio::use_awaitable));
      if (ec) {
        reply.set_status(gfs_chunkserver::MutationStatus::REPLICA_FAILED);
        reply.set_error_message("mutation completion channel closed");
      } else {
        reply.set_status(status);
        if (status != gfs_chunkserver::MutationStatus::MUTATION_OK) {
          reply.set_error_message("failed to apply mutation");
        }
      }
    }
  }

  co_await rpc.finish(reply, grpc::Status::OK);
}

auto Chunkserver::handle_read_chunk(ReadChunkRPC &rpc,
                                    gfs_chunkserver::ReadChunkRequest &request)
    -> asio::awaitable<void> {
  std::uint64_t chunk_version = request.chunk_version();
  std::uint64_t offset = request.offset();
  std::uint64_t length = request.length();
  std::uint64_t chunk_handle = request.chunk_handle();

  if (offset >= config_.chunk_size_bytes_) {
    co_await rpc.finish(
        grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "invalid argument"));
    co_return;
  }

  if (length == 0) {
    co_await rpc.finish(grpc::Status::OK);
    co_return;
  }

  auto res_read = co_await asio::co_spawn(
      store_strand_,
      [self = shared_from_this(), chunk_handle, chunk_version, offset,
       length]() -> asio::awaitable<std::expected<std::string, StorageError>> {
        co_return self->chunk_store_.read_at(chunk_handle, chunk_version,
                                             offset, length);
      },
      asio::use_awaitable);

  if (!res_read) {
    if (res_read.error() == StorageError::ChecksumMismatch ||
        res_read.error() == StorageError::MetaCorrupted) {
      gfs_master::ChunkReport report;
      report.set_chunk_handle(chunk_handle);
      report.set_chunk_version(chunk_version);
      report.set_chunk_size(0);
      report.set_is_corrupted(true);

      std::lock_guard<std::mutex> lk{pending_reports_mutex_};
      pending_chunk_reports_.push_back(std::move(report));
    }
    std::cout << "[Chunk " << server_id_
              << "] ReadChunk handle=" << chunk_handle << " v=" << chunk_version
              << " off=" << offset << " len=" << length
              << " -> ERROR=" << to_string(res_read.error()) << "\n";
    co_await rpc.finish(to_grpc_status(res_read.error()));
    co_return;
  }

  std::string data = std::move(res_read.value());
  std::cout << "[Chunk " << server_id_ << "] ReadChunk handle=" << chunk_handle
            << " v=" << chunk_version << " off=" << offset
            << " req_len=" << length << " -> streaming " << data.size()
            << " bytes (OK)\n";

  std::uint64_t idx = 0;
  std::uint64_t buffer_size = 64 * 1024; // 64kb slice
  gfs_chunkserver::ReadChunkSlice slice;

  while (idx < data.size()) {
    std::uint64_t read_size = std::min(buffer_size, data.size() - idx);
    slice.set_payload(data.data() + idx, read_size);
    bool ok = co_await rpc.write(slice);

    if (!ok) {
      co_await rpc.finish(
          grpc::Status(grpc::StatusCode::CANCELLED, "unable to send data"));
      co_return;
    }

    idx += read_size;
  }

  co_await rpc.finish(grpc::Status::OK);
  co_return;
}

auto Chunkserver::handle_copy_chunk_local(
    CopyChunkLocalRPC &rpc, gfs_chunkserver::CopyChunkLocalRequest &request)
    -> asio::awaitable<void> {
  gfs_chunkserver::CopyChunkLocalReply reply;

  auto src_handle = request.src_handle();
  auto src_version = request.src_version();
  auto dst_handle = request.dst_handle();
  auto dst_version = request.dst_version();
  bool is_primary = request.is_primary();
  auto lease_ttl_ms = request.lease_ttl_ms();

  auto clone_res = co_await asio::co_spawn(
      store_strand_,
      [src_handle, src_version, dst_handle, dst_version,
       self = shared_from_this()]()
          -> asio::awaitable<std::expected<void, StorageError>> {
        co_return self->chunk_store_.copy_chunk_local(src_handle, src_version,
                                                      dst_handle, dst_version);
      },
      asio::use_awaitable);

  if (!clone_res) {
    reply.set_status(to_mutation_status(clone_res.error()));
    reply.set_error_message(std::string{to_string(clone_res.error())});
    co_await rpc.finish(reply, grpc::Status::OK);
    co_return;
  }

  if (is_primary) {
    auto now = std::chrono::steady_clock::now();
    active_leases_[dst_handle] = ActiveLease{
        dst_version, now + std::chrono::milliseconds{lease_ttl_ms}, false};
  } else {
    active_leases_.erase(dst_handle);
  }

  auto fail_pending = [](ChunkMutationState &state) {
    if (auto *sec = std::get_if<SecondaryMutationStatus>(&state);
        sec != nullptr) {
      for (auto &[_, pm] : sec->pending) {
        pm.done_ch->try_send(boost::system::error_code{},
                             gfs_chunkserver::MutationStatus::STALE_VERSION);
        pm.done_ch->close();
      }
      sec->pending.clear();
    }
  };

  auto &state_ptr = chunk_states_[dst_handle];
  if (!state_ptr) {
    if (is_primary) {
      state_ptr = std::make_shared<ChunkMutationState>(
          PrimaryMutationstatus{dst_version});
    } else {
      state_ptr = std::make_shared<ChunkMutationState>(
          SecondaryMutationStatus{dst_version});
    }
  } else if (is_primary) {
    if (!std::holds_alternative<PrimaryMutationstatus>(*state_ptr) ||
        std::get<PrimaryMutationstatus>(*state_ptr).chunk_version !=
            dst_version) {
      fail_pending(*state_ptr);
      state_ptr = std::make_shared<ChunkMutationState>(
          PrimaryMutationstatus{dst_version});
    }
  } else {
    if (!std::holds_alternative<SecondaryMutationStatus>(*state_ptr) ||
        std::get<SecondaryMutationStatus>(*state_ptr).chunk_version !=
            dst_version) {
      fail_pending(*state_ptr);
      state_ptr = std::make_shared<ChunkMutationState>(
          SecondaryMutationStatus{dst_version});
    }
  }

  reply.set_status(gfs_chunkserver::MutationStatus::MUTATION_OK);
  std::cout << "[Chunk " << server_id_ << "] CopyChunkLocal src=" << src_handle
            << "(v=" << src_version << ") -> dst=" << dst_handle
            << "(v=" << dst_version << ") role="
            << (is_primary ? "PRIMARY" : "SECONDARY") << "\n";
  co_await rpc.finish(reply, grpc::Status::OK);
}

} // namespace gfs
