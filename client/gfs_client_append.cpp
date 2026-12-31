#include "gfs_client.hpp"
#include "common/endian_helper.hpp"

#include <absl/crc/crc32c.h>
#include <agrpc/client_rpc.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <grpcpp/client_context.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <expected>
#include <functional>
#include <future>
#include <iostream>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace gfs {

namespace {
void append_u32_le(std::string &out, std::uint32_t val) {
  const std::uint32_t le = to_little_endian_32(val);
  out.append(reinterpret_cast<const char *>(&le), sizeof(le));
}

void append_u64_le(std::string &out, std::uint64_t val) {
  const std::uint64_t le = to_little_endian_64(val);
  out.append(reinterpret_cast<const char *>(&le), sizeof(le));
}

auto read_u32_le(const char *ptr) -> std::uint32_t {
  std::uint32_t le = 0;
  std::memcpy(&le, ptr, sizeof(le));
  return from_little_endian_32(le);
}

auto read_u64_le(const char *ptr) -> std::uint64_t {
  std::uint64_t le = 0;
  std::memcpy(&le, ptr, sizeof(le));
  return from_little_endian_64(le);
}
} // namespace

auto GfsClient::get_append_chunk_hint(const std::string &path)
    -> std::uint64_t {
  std::lock_guard<std::mutex> lk{append_hint_mutex_};
  if (auto it = append_chunk_hint_.find(path);
      it != append_chunk_hint_.end()) {
    return it->second;
  }
  return 0;
}

void GfsClient::update_append_chunk_hint(const std::string &path,
                                         std::uint64_t chunk_index) {
  std::lock_guard<std::mutex> lk{append_hint_mutex_};
  auto &hint = append_chunk_hint_[path];
  if (chunk_index > hint) {
    hint = chunk_index;
  }
}

auto GfsClient::poll_commit_record_append(
    gfs_chunkserver::CommitRecordAppendRequest &req,
    std::string primary_endpoint)
    -> asio::awaitable<
        std::expected<gfs_chunkserver::CommitRecordAppendReply, grpc::Status>> {
  using RPC = agrpc::ClientRPC<&gfs_chunkserver::ChunkserverService::Stub::
                                   PrepareAsyncCommitRecordAppend>;

  grpc::ClientContext client_context;
  // Extra headroom over poll_apply_mutation's 6s deadline so Primary can run
  // store_strand_ + fan-out and return a structured REPLICA_FAILED.
  client_context.set_deadline(std::chrono::system_clock::now() +
                              std::chrono::seconds(8));

  auto stub_ = get_or_create_chunkserver_stub(primary_endpoint);
  gfs_chunkserver::CommitRecordAppendReply reply;

  grpc::Status status =
      co_await RPC::request(*grpc_context_, *stub_, client_context, req, reply);

  if (!status.ok()) {
    co_return std::unexpected(status);
  }

  co_return reply;
}

auto GfsClient::append_async(const std::string &path, std::string_view record)
    -> asio::awaitable<std::expected<std::uint64_t, ClientError>> {
  if (record.empty()) {
    co_return std::unexpected(
        ClientError{.message = "Record append payload must not be empty"});
  }
  if (record.size() > config_.max_record_append_bytes_) {
    co_return std::unexpected(
        ClientError{.message = "Record append exceeds max_record_append_bytes (" +
                               std::to_string(record.size()) + " > " +
                               std::to_string(config_.max_record_append_bytes_) +
                               ")"});
  }

  std::uint64_t chunk_index = get_append_chunk_hint(path);
  int tier1_attempts = 0; // Same cached lease, fresh data_id + PushData
  int tier2_attempts = 0; // Invalidate lease, re-ask Master
  int chunk_advances = 0; // Safety bound for CHUNK_FULL_RETRY_NEXT loops
  constexpr int kMaxChunkAdvances = 1024;

  auto retry_tier2 = [&]() -> asio::awaitable<bool> {
    invalidate_lease(path, chunk_index);
    tier1_attempts = 0;
    if (++tier2_attempts >= options_.max_tier2_retries) {
      co_return false;
    }
    asio::steady_timer timer{*grpc_context_};
    timer.expires_after(options_.tier2_backoff);
    co_await timer.async_wait(asio::use_awaitable);
    co_return true;
  };

  auto retry_tier1 = [&]() -> asio::awaitable<bool> {
    if (++tier1_attempts >= options_.max_tier1_retries) {
      co_return false;
    }
    asio::steady_timer timer{*grpc_context_};
    timer.expires_after(options_.tier1_backoff);
    co_await timer.async_wait(asio::use_awaitable);
    co_return true;
  };

  while (true) {
    // Steps 1-2: Resolve (or allocate) the target chunk's write lease.
    std::optional<LeaseEntry> lease = get_cached_lease(path, chunk_index);

    if (!lease) {
      std::cout << "[Client " << client_id_
                << "] Append Step 1-2: Lease CACHE MISS path=" << path
                << " chunk_idx=" << chunk_index << " -> asking Master\n";
      gfs_master::GetWriteLeaseRequest lease_request;
      lease_request.set_path(path);
      lease_request.set_chunk_index(chunk_index);
      lease_request.set_create_if_missing(true);

      auto write_lease_res = co_await poll_get_write_lease(lease_request);
      if (!write_lease_res) {
        if (!(co_await retry_tier2())) {
          co_return std::unexpected(
              ClientError{.message = "GetWriteLease RPC failed during append: " +
                                     write_lease_res.error().error_message()});
        }
        continue;
      }

      auto write_lease_reply = std::move(write_lease_res.value());
      if (write_lease_reply.status() != gfs_master::MasterStatus::MASTER_OK) {
        if (!(co_await retry_tier2())) {
          co_return std::unexpected(ClientError{
              .message = "GetWriteLease rejected by master during append: " +
                         write_lease_reply.error_message()});
        }
        continue;
      }

      put_cached_lease(path, chunk_index, write_lease_reply);

      lease = get_cached_lease(path, chunk_index);
      if (!lease) {
        if (!(co_await retry_tier2())) {
          co_return std::unexpected(ClientError{
              .message =
                  "Received immediately-expired lease from master during append"});
        }
        continue;
      }
    }

    // Step 3: Push data with a fresh data_id down the closest-first chain.
    std::vector<std::string> chain = order_replicas_closest_first(
        lease->primary_endpoint, lease->secondary_endpoints);
    if (chain.empty()) {
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(
            ClientError{.message = "No replicas returned for append chunk"});
      }
      continue;
    }

    std::string data_id = make_unique_data_id();
    std::cout << "[Client " << client_id_
              << "] Append Step 3: PushData data_id=" << data_id
              << " chunk_idx=" << chunk_index
              << " handle=" << lease->chunk_handle
              << " v=" << lease->chunk_version
              << " bytes=" << record.size() << "\n";

    auto res_push_data =
        co_await poll_push_data(record, 0, chain[0], chain, data_id);

    if (!res_push_data || !res_push_data->ok()) {
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(
            ClientError{.message = "PushData failed during append"});
      }
      continue;
    }

    // Step 4: CommitRecordAppend at Primary (Primary picks the offset).
    gfs_chunkserver::CommitRecordAppendRequest req;
    req.set_chunk_handle(lease->chunk_handle);
    req.set_chunk_version(lease->chunk_version);
    req.set_data_id(data_id);
    req.set_length(record.size());
    for (const auto &ep : lease->secondary_endpoints) {
      req.add_secondary_endpoints(ep);
    }

    std::cout << "[Client " << client_id_
              << "] Append Step 4: CommitRecordAppend data_id=" << data_id
              << " handle=" << lease->chunk_handle
              << " v=" << lease->chunk_version << " len=" << record.size()
              << " -> primary=" << lease->primary_endpoint << "\n";

    auto res_commit =
        co_await poll_commit_record_append(req, lease->primary_endpoint);

    if (!res_commit) {
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(ClientError{
            .message = "CommitRecordAppend RPC failed: " +
                       res_commit.error().error_message()});
      }
      continue;
    }

    const auto status = res_commit->status();

    if (status == gfs_chunkserver::MutationStatus::MUTATION_OK) {
      update_append_chunk_hint(path, chunk_index);
      const std::uint64_t file_offset =
          chunk_index * config_.chunk_size_bytes_ +
          res_commit->assigned_offset();
      std::cout << "[Client " << client_id_
                << "] Append Step 7: MUTATION_OK data_id=" << data_id
                << " chunk_idx=" << chunk_index
                << " chunk_off=" << res_commit->assigned_offset()
                << " file_off=" << file_offset << "\n";
      co_return file_offset;
    }

    // Chunk full: advance to next chunk without consuming failure retries.
    if (status == gfs_chunkserver::MutationStatus::CHUNK_FULL_RETRY_NEXT) {
      if (++chunk_advances > kMaxChunkAdvances) {
        co_return std::unexpected(ClientError{
            .message = "Exceeded max chunk advances during record append"});
      }
      ++chunk_index;
      update_append_chunk_hint(path, chunk_index);
      tier1_attempts = 0;
      tier2_attempts = 0;
      std::cout << "[Client " << client_id_
                << "] Append CHUNK_FULL_RETRY_NEXT -> advancing to chunk_idx="
                << chunk_index << "\n";
      continue;
    }

    // Lease/version/chunk mismatch -> Tier 2 (invalidate cache, ask Master).
    if (status == gfs_chunkserver::MutationStatus::NOT_LEASE_HOLDER ||
        status == gfs_chunkserver::MutationStatus::STALE_VERSION ||
        status == gfs_chunkserver::MutationStatus::CHUNK_NOT_FOUND) {
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(ClientError{
            .message = "CommitRecordAppend failed (Tier 2 exhausted): " +
                       res_commit->error_message()});
      }
      continue;
    }

    // Transient buffer/replica error -> Tier 1 (re-push fresh data_id) then
    // escalate to Tier 2.
    if (status == gfs_chunkserver::MutationStatus::BUFFER_EXPIRED ||
        status == gfs_chunkserver::MutationStatus::REPLICA_FAILED) {
      if (co_await retry_tier1()) {
        continue;
      }
      if (!(co_await retry_tier2())) {
        co_return std::unexpected(ClientError{
            .message = "CommitRecordAppend failed (Tier 1 & 2 exhausted): " +
                       res_commit->error_message()});
      }
      continue;
    }

    co_return std::unexpected(
        ClientError{.message = "CommitRecordAppend non-retryable error: " +
                               res_commit->error_message()});
  }
}

auto GfsClient::append(const std::string &path, std::string_view record)
    -> std::expected<std::uint64_t, ClientError> {
  std::promise<std::expected<std::uint64_t, ClientError>> prom;
  auto fut = prom.get_future();
  asio::co_spawn(
      io_context_,
      [this, &path, record, &prom]() -> asio::awaitable<void> {
        prom.set_value(co_await append_async(path, record));
      },
      asio::detached);
  return fut.get();
}

auto GfsClient::encode_record(std::uint64_t writer_id, std::uint64_t seq,
                              std::string_view payload) -> std::string {
  std::string out;
  out.reserve(kRecordHeaderSize + payload.size() + kRecordFooterSize);
  append_u32_le(out, kRecordMagic);
  append_u64_le(out, writer_id);
  append_u64_le(out, seq);
  append_u32_le(out, static_cast<std::uint32_t>(payload.size()));
  out.append(payload);
  const auto crc = static_cast<std::uint32_t>(absl::ComputeCrc32c(out));
  append_u32_le(out, crc);
  return out;
}

auto GfsClient::scan_records(
    std::string_view chunk_data, std::uint64_t base_file_offset,
    std::set<std::pair<std::uint64_t, std::uint64_t>> &seen)
    -> std::vector<FramedRecord> {
  std::vector<FramedRecord> out;
  std::size_t pos = 0;

  while (pos + kRecordHeaderSize + kRecordFooterSize <= chunk_data.size()) {
    const std::uint32_t magic = read_u32_le(chunk_data.data() + pos);
    if (magic != kRecordMagic) {
      ++pos; // Zero padding or inconsistent leftover bytes
      continue;
    }

    const std::uint64_t writer_id = read_u64_le(chunk_data.data() + pos + 4);
    const std::uint64_t seq = read_u64_le(chunk_data.data() + pos + 12);
    const std::uint32_t payload_len = read_u32_le(chunk_data.data() + pos + 20);
    const std::size_t total_len =
        kRecordHeaderSize + payload_len + kRecordFooterSize;

    if (pos + total_len > chunk_data.size()) {
      ++pos; // Truncated tail or false magic match
      continue;
    }

    const auto expected_crc = static_cast<std::uint32_t>(absl::ComputeCrc32c(
        chunk_data.substr(pos, kRecordHeaderSize + payload_len)));
    const std::uint32_t actual_crc =
        read_u32_le(chunk_data.data() + pos + kRecordHeaderSize + payload_len);
    if (expected_crc != actual_crc) {
      ++pos; // Torn/corrupted record fragment
      continue;
    }

    // Deduplicate records written more than once due to client retries.
    if (seen.emplace(writer_id, seq).second) {
      FramedRecord rec;
      rec.writer_id = writer_id;
      rec.seq = seq;
      rec.file_offset = base_file_offset + pos;
      rec.payload.assign(chunk_data.data() + pos + kRecordHeaderSize,
                         payload_len);
      out.push_back(std::move(rec));
    }

    pos += total_len;
  }

  return out;
}

auto GfsClient::append_record_async(const std::string &path,
                                    std::string_view payload)
    -> asio::awaitable<std::expected<std::uint64_t, ClientError>> {
  const std::size_t framed_len =
      kRecordHeaderSize + payload.size() + kRecordFooterSize;
  if (framed_len > config_.max_record_append_bytes_) {
    co_return std::unexpected(ClientError{
        .message = "Framed record exceeds max_record_append_bytes (" +
                   std::to_string(framed_len) + " > " +
                   std::to_string(config_.max_record_append_bytes_) + ")"});
  }

  const std::uint64_t writer_id = std::hash<std::string>{}(client_id_);
  const std::uint64_t seq = record_seq_.fetch_add(1);
  const std::string frame = encode_record(writer_id, seq, payload);

  co_return co_await append_async(path, frame);
}

auto GfsClient::append_record(const std::string &path, std::string_view payload)
    -> std::expected<std::uint64_t, ClientError> {
  std::promise<std::expected<std::uint64_t, ClientError>> prom;
  auto fut = prom.get_future();
  asio::co_spawn(
      io_context_,
      [this, &path, payload, &prom]() -> asio::awaitable<void> {
        prom.set_value(co_await append_record_async(path, payload));
      },
      asio::detached);
  return fut.get();
}

auto GfsClient::read_records_async(const std::string &path)
    -> asio::awaitable<std::expected<std::vector<FramedRecord>, ClientError>> {
  std::vector<FramedRecord> results;
  std::set<std::pair<std::uint64_t, std::uint64_t>> seen;

  for (std::uint64_t chunk_idx = 0;; ++chunk_idx) {
    // Check/prefetch location directly so MASTER_NOT_FOUND cleanly ends EOF
    // (including for empty files or files ending on an exact CHUNK_SIZE).
    if (!get_cached_read_location(path, chunk_idx)) {
      gfs_master::GetFileChunksRequest req;
      req.set_path(path);
      req.set_start_chunk_index(chunk_idx);
      req.set_count(options_.read_prefetch_count);
      auto loc_res = co_await poll_get_file_chunks(req);
      if (!loc_res) {
        co_return std::unexpected(
            ClientError{.message = "GetFileChunks RPC failed: " +
                                   loc_res.error().error_message()});
      }
      if (loc_res->status() == gfs_master::MasterStatus::MASTER_NOT_FOUND ||
          loc_res->chunks().empty()) {
        break;
      }
      if (loc_res->status() != gfs_master::MasterStatus::MASTER_OK) {
        co_return std::unexpected(ClientError{
            .message = "GetFileChunks failed: " + loc_res->error_message()});
      }
      for (const auto &chunk_loc : loc_res->chunks()) {
        put_cached_read_location(path, chunk_loc);
      }
    }

    auto chunk_res = co_await read_single_chunk(path, chunk_idx, 0,
                                                config_.chunk_size_bytes_);
    if (!chunk_res) {
      co_return std::unexpected(chunk_res.error());
    }

    auto recs = scan_records(*chunk_res, chunk_idx * config_.chunk_size_bytes_,
                             seen);
    for (auto &rec : recs) {
      results.push_back(std::move(rec));
    }

    if (chunk_res->size() < config_.chunk_size_bytes_) {
      break; // Short read means EOF on the final chunk.
    }
  }

  co_return results;
}

auto GfsClient::read_records(const std::string &path)
    -> std::expected<std::vector<FramedRecord>, ClientError> {
  std::promise<std::expected<std::vector<FramedRecord>, ClientError>> prom;
  auto fut = prom.get_future();
  asio::co_spawn(
      io_context_,
      [this, &path, &prom]() -> asio::awaitable<void> {
        prom.set_value(co_await read_records_async(path));
      },
      asio::detached);
  return fut.get();
}

} // namespace gfs
