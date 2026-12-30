#include "gfs_client.hpp"

#include <agrpc/client_rpc.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <grpcpp/client_context.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <expected>
#include <future>
#include <iostream>
#include <optional>
#include <string>
#include <vector>

namespace gfs {

auto GfsClient::poll_get_file_chunks(gfs_master::GetFileChunksRequest &request)
    -> asio::awaitable<
        std::expected<gfs_master::GetFileChunksReply, grpc::Status>> {
  using RPC = agrpc::ClientRPC<
      &gfs_master::MasterService::Stub::PrepareAsyncGetFileChunks>;

  grpc::ClientContext client_context;
  client_context.set_deadline(std::chrono::system_clock::now() +
                              std::chrono::seconds(6));

  gfs_master::GetFileChunksReply reply;
  grpc::Status status = co_await RPC::request(*grpc_context_, *master_stub_,
                                              client_context, request, reply);

  if (!status.ok()) {
    co_return std::unexpected(status);
  }

  co_return reply;
}

auto GfsClient::poll_read_chunk(const std::string &endpoint,
                                gfs_chunkserver::ReadChunkRequest &request)
    -> asio::awaitable<std::expected<std::string, grpc::Status>> {
  using RPC = agrpc::ClientRPC<
      &gfs_chunkserver::ChunkserverService::Stub::PrepareAsyncReadChunk>;

  RPC rpc{*grpc_context_};
  rpc.context().set_deadline(std::chrono::system_clock::now() +
                             std::chrono::seconds(10));

  auto stub_ = get_or_create_chunkserver_stub(endpoint);
  if (!(co_await rpc.start(*stub_, request))) {
    co_return std::unexpected(co_await rpc.finish());
  }

  std::string out;
  out.reserve(static_cast<std::size_t>(request.length()));
  gfs_chunkserver::ReadChunkSlice slice;
  while (co_await rpc.read(slice)) {
    out.append(slice.payload());
  }

  const grpc::Status status = co_await rpc.finish();
  if (!status.ok()) {
    co_return std::unexpected(status);
  }

  co_return out;
}

auto GfsClient::read_single_chunk(const std::string &path,
                                  std::uint64_t chunk_index,
                                  std::uint64_t chunk_offset,
                                  std::uint64_t bytes_to_read)
    -> asio::awaitable<std::expected<std::string, ClientError>> {
  for (int i = 0; i < 2; i++) {
    std::optional<ChunkLocationEntry> loc =
        get_cached_read_location(path, chunk_index);

    if (!loc) {
      std::cout << "[Client " << client_id_ << "] Read: CACHE MISS path="
                << path << " chunk_idx=" << chunk_index
                << " -> asking Master (prefetch="
                << options_.read_prefetch_count << ")\n";
      gfs_master::GetFileChunksRequest request;
      request.set_count(options_.read_prefetch_count);
      request.set_path(path);
      request.set_start_chunk_index(chunk_index);

      auto res_file_chunks = co_await poll_get_file_chunks(request);

      if (!res_file_chunks) {
        continue;
      }

      auto file_chunks = std::move(res_file_chunks.value());

      if (file_chunks.status() != gfs_master::MasterStatus::MASTER_OK) {
        continue;
      }

      for (const auto &chunk_loc : file_chunks.chunks()) {
        put_cached_read_location(path, chunk_loc);
      }

      loc = get_cached_read_location(path, chunk_index);
      if (!loc) {
        co_return std::unexpected(
            ClientError{.message = "chunk not found: " + path +
                                   " index=" + std::to_string(chunk_index)});
      }
    }

    if (loc->replica_endpoints.empty()) {
      invalidate_read_location(path, chunk_index);
      continue;
    }

    std::vector<std::string> rest(loc->replica_endpoints.begin() + 1,
                                  loc->replica_endpoints.end());
    auto ordered =
        order_replicas_closest_first(loc->replica_endpoints[0], rest);

    std::optional<std::string> chunk_data;
    for (auto &endpoint : ordered) {
      gfs_chunkserver::ReadChunkRequest request;
      request.set_chunk_handle(loc->chunk_handle);
      request.set_chunk_version(loc->chunk_version);
      request.set_offset(chunk_offset);
      request.set_length(bytes_to_read);
      auto res_poll_read = co_await poll_read_chunk(endpoint, request);

      if (res_poll_read) {
        std::cout << "[Client " << client_id_ << "] Read: path=" << path
                  << " chunk_idx=" << chunk_index
                  << " handle=" << loc->chunk_handle
                  << " v=" << loc->chunk_version
                  << " from=" << endpoint
                  << " got=" << res_poll_read->size() << " bytes (OK)\n";
        chunk_data = std::move(res_poll_read.value());
        break;
      }

      std::cout << "[Client " << client_id_ << "] Read: FAIL path=" << path
                << " chunk_idx=" << chunk_index
                << " from=" << endpoint
                << " code=" << res_poll_read.error().error_code()
                << " msg=" << res_poll_read.error().error_message() << "\n";
      if (res_poll_read.error().error_code() ==
          grpc::StatusCode::FAILED_PRECONDITION) {
        invalidate_read_location(path, chunk_index);
        break;
      }
    }

    if (!chunk_data) {
      invalidate_read_location(path, chunk_index);
      continue;
    }

    co_return std::move(*chunk_data);
  }

  co_return std::unexpected(ClientError{.message = "error in reading"});
}

auto GfsClient::read_async(const std::string &path, std::uint64_t file_offset,
                           std::uint64_t length)
    -> asio::awaitable<std::expected<std::string, ClientError>> {
  std::string out;
  out.reserve(static_cast<std::size_t>(length));

  std::uint64_t pos = 0;
  while (pos < length) {
    const std::uint64_t chunk_idx =
        (file_offset + pos) / config_.chunk_size_bytes_;
    const std::uint64_t chunk_offset =
        (file_offset + pos) % config_.chunk_size_bytes_;
    const std::uint64_t want = std::min<std::uint64_t>(
        length - pos, config_.chunk_size_bytes_ - chunk_offset);

    auto res = co_await read_single_chunk(path, chunk_idx, chunk_offset, want);
    if (!res) {
      co_return std::unexpected(res.error());
    }
    const std::size_t got = res->size();
    out.append(*res);
    pos += got;
    if (got < want) {
      break; // Hit EOF (short read)
    }
  }

  co_return out;
}

auto GfsClient::read(const std::string &path, std::uint64_t file_offset,
                     std::uint64_t length)
    -> std::expected<std::string, ClientError> {
  std::promise<std::expected<std::string, ClientError>> prom;
  auto fut = prom.get_future();
  asio::co_spawn(
      io_context_,
      [this, &path, file_offset, length, &prom]() -> asio::awaitable<void> {
        prom.set_value(co_await read_async(path, file_offset, length));
      },
      asio::detached);
  return fut.get();
}
} // namespace gfs
