#pragma once

#include "common/gfs_config.hpp"
#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_chunkserver.pb.h"
#include "gfs_master.grpc.pb.h"
#include "gfs_master.pb.h"
#include "server_shutdown.hpp"
#include "storage/chunk_store.hpp"
#include "storage/mutation_data_cache.hpp"
#include <agrpc/default_server_rpc_traits.hpp>
#include <agrpc/detail/forward.hpp>
#include <atomic>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>
#include <boost/asio/experimental/channel_error.hpp>
#include <boost/asio/experimental/concurrent_channel.hpp>
#include <boost/asio/experimental/parallel_group.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/thread_pool.hpp>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <grpcpp/server.h>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>

namespace gfs {

namespace asio = boost::asio;

class Chunkserver : public std::enable_shared_from_this<Chunkserver> {
public:
  using UpdateChunkVersionRPC =
      agrpc::ServerRPC<&gfs_chunkserver::ChunkserverService::AsyncService::
                           RequestUpdateChunkVersion>;

  struct PushDataRPCTraits : agrpc::DefaultServerRPCTraits {
    static constexpr bool NOTIFY_WHEN_DONE = true;
  };

  using PushDataRPC = agrpc::ServerRPC<
      &gfs_chunkserver::ChunkserverService::AsyncService::RequestPushData,
      PushDataRPCTraits>;

  using ClientStreamingPushDataRPC = agrpc::ClientRPC<
      &gfs_chunkserver::ChunkserverService::Stub::PrepareAsyncPushData>;

  using CommitWriteRPC = agrpc::ServerRPC<
      &gfs_chunkserver::ChunkserverService::AsyncService::RequestCommitWrite>;
  using CommitRecordAppendRPC =
      agrpc::ServerRPC<&gfs_chunkserver::ChunkserverService::AsyncService::
                           RequestCommitRecordAppend>;
  // rpc ApplyMutation(ApplyMutationRequest) returns (ApplyMutationReply);
  using ApplyMutationRPC = agrpc::ServerRPC<
      &gfs_chunkserver::ChunkserverService::AsyncService::RequestApplyMutation>;

  using ReadChunkRPC = agrpc::ServerRPC<
      &gfs_chunkserver::ChunkserverService::AsyncService::RequestReadChunk>;

  using CopyChunkLocalRPC =
      agrpc::ServerRPC<&gfs_chunkserver::ChunkserverService::AsyncService::
                           RequestCopyChunkLocal>;

private:
  struct Passkey {
    explicit Passkey() = default;
  };

  struct ActiveLease {
    std::uint64_t version{0};
    std::chrono::steady_clock::time_point local_expiry{};
    /*
      track if a client ask for lease to write and the chunk_server is primary
      dirty_since_last_hb = true, when updatingversion
      also we false it if
      chunk is in extended lease
      erase the chunk if it is not in reply.extended_lease_handles

      Note: only when client ask for write we do dirty_since_last_hb=true, as
      not overwhelm when using HeartBeat
    */
    bool dirty_since_last_hb{false}; // stays false in Step 4 so leases expire!
  };

  auto get_or_create_data_stub(const std::string &endpoint)
      -> gfs_chunkserver::ChunkserverService::Stub *;

  auto get_or_create_control_stub(const std::string &endpoint)
      -> gfs_chunkserver::ChunkserverService::Stub *;

public:
  static auto create(std::string server_id, std::string rack_id,
                     std::filesystem::path data_dir, std::string host,
                     std::string master_endpoint,
                     GfsConfig config = GfsConfig{},
                     std::size_t num_threads = 4, bool register_signals = true)
      -> std::shared_ptr<Chunkserver> {
    auto server = std::make_shared<Chunkserver>(
        Passkey{}, std::move(server_id), std::move(rack_id),
        std::move(data_dir), std::move(host), std::move(master_endpoint),
        std::move(config), num_threads, register_signals);
    server->init();
    return server;
  }

  explicit Chunkserver(Passkey, std::string server_id, std::string rack_id,
                       std::filesystem::path data_dir, std::string host,
                       std::string master_endpoint,
                       GfsConfig config = GfsConfig{},
                       std::size_t num_threads = 4,
                       bool register_signals = true);

  ~Chunkserver();

  void init();
  void register_handlers();
  void run();
  void stop();

  auto handle_update_chunk_version(
      UpdateChunkVersionRPC &rpc,
      gfs_chunkserver::UpdateChunkVersionRequest &request)
      -> asio::awaitable<void>;

  auto handle_client_streaming_push_data(PushDataRPC &rpc)
      -> asio::awaitable<void>;

  auto handle_commit_write(CommitWriteRPC &rpc,
                           gfs_chunkserver::CommitWriteRequest &request)
      -> asio::awaitable<void>;

  auto
  handle_commit_record_append(CommitRecordAppendRPC &rpc,
                              gfs_chunkserver::CommitRecordAppendRequest &req)
      -> asio::awaitable<void>;

  //      rpc ApplyMutation(ApplyMutationRequest) returns (ApplyMutationReply);
  auto handle_apply_mutation(ApplyMutationRPC &rpc,
                             gfs_chunkserver::ApplyMutationRequest &req)
      -> asio::awaitable<void>;

  auto handle_read_chunk(ReadChunkRPC &rpc,
                         gfs_chunkserver::ReadChunkRequest &request)
      -> asio::awaitable<void>;

  auto handle_copy_chunk_local(CopyChunkLocalRPC &rpc,
                               gfs_chunkserver::CopyChunkLocalRequest &request)
      -> asio::awaitable<void>;

  auto drain_pending_mutations(std::uint64_t chunk_handle,
                               std::uint64_t active_version)
      -> asio::awaitable<void>;

  auto poll_apply_mutation(gfs_chunkserver::ApplyMutationRequest &req,
                           std::string endpoint)
      -> asio::awaitable<gfs_chunkserver::ApplyMutationReply>;

  auto poll_push_data(gfs_chunkserver::DataSlice &data, std::string &endpoint,
                      gfs_chunkserver::PushHeader &header,
                      ClientStreamingPushDataRPC &rpc)
      -> asio::awaitable<std::expected<void, gfs_chunkserver::MutationStatus>>;

  auto start_heart_beats() -> asio::awaitable<void>;

  auto clone_chunk(std::vector<gfs_master::CloneCommand> to_clone)
      -> asio::awaitable<void>;

  auto poll_read_chunk(const std::string &endpoint,
                       gfs_chunkserver::ReadChunkRequest &request)
      -> asio::awaitable<std::expected<std::string, grpc::Status>>;

  [[nodiscard]] auto port() const noexcept -> int { return bound_port_; }
  [[nodiscard]] auto advertised_endpoint() const noexcept
      -> const std::string & {
    return advertised_endpoint_;
  }
  [[nodiscard]] auto server_id() const noexcept -> const std::string & {
    return server_id_;
  }
  [[nodiscard]] auto mutation_cache() const noexcept
      -> const std::shared_ptr<MutationDataCache> & {
    return mutation_cache_;
  }

private:
  // Identity & config
  std::string server_id_;
  std::string rack_id_;
  std::filesystem::path data_dir_;
  std::string host_;
  int bound_port_{0};
  std::string advertised_endpoint_;
  std::string master_endpoint_;
  GfsConfig config_;
  bool register_signals_{true};
  std::atomic<bool> stopped_{false};

  // mutation cache used during PushData
  std::shared_ptr<MutationDataCache> mutation_cache_;

  // gRPC services / stubs
  gfs_chunkserver::ChunkserverService::AsyncService chunkserver_service_;
  std::unique_ptr<gfs_master::MasterService::Stub> master_stub_;

  // Control plane (UpdateChunkVersion + Heartbeat)
  asio::io_context control_io_context_;
  std::unique_ptr<agrpc::GrpcContext> control_grpc_context_;
  asio::executor_work_guard<asio::io_context::executor_type>
      control_work_guard_;

  // Data plane (idle in Step 4; kept alive for Steps 5-6)
  asio::io_context data_io_context_;
  std::unique_ptr<agrpc::GrpcContext> data_grpc_context_;
  asio::executor_work_guard<asio::io_context::executor_type> data_work_guard_;
  std::jthread data_thread_;

  // Periodic heartbeat timer
  asio::steady_timer heartbeat_timer_;

  // Disk I/O pool + strand (ChunkStore has no internal mutex)
  asio::thread_pool thread_pool_;
  asio::strand<asio::thread_pool::executor_type> store_strand_;

  // gRPC server lifecycle
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<helper::ServerShutdown> server_shutdown_;

  // Storage & lease state (active_leases_ accessed on control context only)
  ChunkStore chunk_store_;
  std::unordered_map<std::uint64_t, ActiveLease> active_leases_;

  // Delta chunk reports (completed clones, newly detected bitrot) drained into
  // routine heartbeats. Guarded by mutex because producers run on
  // data_io_context_ while start_heart_beats() runs on control_io_context_.
  std::mutex pending_reports_mutex_;
  std::vector<gfs_master::ChunkReport> pending_chunk_reports_;

  // Separate stub caches per gRPC context so control and data threads never
  // share an unsynchronized map.
  std::unordered_map<std::string,
                     std::unique_ptr<gfs_chunkserver::ChunkserverService::Stub>>
      control_stub_cache_;
  std::unordered_map<std::string,
                     std::unique_ptr<gfs_chunkserver::ChunkserverService::Stub>>
      data_stub_cache_;

  // -------------- handle mutation related --------
  struct PrimaryMutationstatus {
    std::uint64_t chunk_version{};
    std::uint64_t next_serial{1};

    PrimaryMutationstatus(std::uint64_t c) : chunk_version(c) {}
  };

  using MutationDoneChannel = asio::experimental::concurrent_channel<void(
      boost::system::error_code, gfs_chunkserver::MutationStatus)>;

  struct PendingMutation {
    gfs_chunkserver::MutationOpType op_type;
    std::uint64_t chunk_version{};
    std::uint64_t offset{0};
    std::uint64_t length{0};

    // ptr to buffer in lru, keeps it alive till drain
    std::shared_ptr<const MutationDataCache::Entry> cached_data;

    // channel to wake up waiting handle_apply_mutation RPC
    std::shared_ptr<MutationDoneChannel> done_ch;
  };
  struct SecondaryMutationStatus {
    std::uint64_t chunk_version{};
    // next serial number to execute on disk
    std::uint64_t expected_serial{1};

    // draining is basically a 1-line guard against that duplicate-in-flight
    // case
    bool is_draining = false;
    // {serial number, PendingMutation}
    std::map<std::uint64_t, PendingMutation> pending;
    SecondaryMutationStatus(std::uint64_t c) : chunk_version(c) {}
  };

  using ChunkMutationState =
      std::variant<PrimaryMutationstatus, SecondaryMutationStatus>;
  std::unordered_map<std::uint64_t, std::shared_ptr<ChunkMutationState>>
      chunk_states_;
};

} // namespace gfs
