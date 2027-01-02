#pragma once

#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_chunkserver.pb.h"
#include "gfs_master.grpc.pb.h"
#include "gfs_master.pb.h"
#include "master_state.hpp"
#include "server_shutdown.hpp"
#include <agrpc/detail/forward.hpp>
#include <atomic>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/experimental/concurrent_channel.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/thread_pool.hpp>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <grpcpp/server.h>
#include <grpcpp/support/status.h>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace gfs {

namespace asio = boost::asio;

class MasterServer : public std::enable_shared_from_this<MasterServer> {
public:
  using CreateFileRPC = agrpc::ServerRPC<
      &gfs_master::MasterService::AsyncService::RequestCreateFile>;

  using MkdirRPC =
      agrpc::ServerRPC<&gfs_master::MasterService::AsyncService::RequestMkdir>;

  using DeleteFileRPC = agrpc::ServerRPC<
      &gfs_master::MasterService::AsyncService::RequestDeleteFile>;

  using SnapshotRPC = agrpc::ServerRPC<
      &gfs_master::MasterService::AsyncService::RequestSnapshot>;

  using GetFileChunksRPC = agrpc::ServerRPC<
      &gfs_master::MasterService::AsyncService::RequestGetFileChunks>;

  using GetWriteLeaseRPC = agrpc::ServerRPC<
      &gfs_master::MasterService::AsyncService::RequestGetWriteLease>;

  using HeartbeatRPC = agrpc::ServerRPC<
      &gfs_master::MasterService::AsyncService::RequestHeartbeat>;

private:
  struct Passkey {
    explicit Passkey() = default;
  };

  auto get_or_create_stub(const std::string &endpoint)
      -> gfs_chunkserver::ChunkserverService::Stub *;

  struct SyncSummary {
    bool is_primary_ok{false};
    std::vector<std::string> healthy_secondaries;
    std::vector<std::string> failed_secondaries;
  };
  auto sync_version_to_replicas(const gfs_master::GetWriteLeaseReply &reply,
                                bool create_if_missing)
      -> asio::awaitable<std::optional<SyncSummary>>;
  auto copy_chunk_on_replicas(
      const MasterState::PrepareWriteLeaseResult &result)
      -> asio::awaitable<std::optional<SyncSummary>>;

public:
  static auto
  create(std::string host, std::shared_ptr<MasterState> state,
         std::size_t num_threads = 4, bool register_signals = true,
         std::chrono::milliseconds watchdog_interval =
             std::chrono::milliseconds{1000},
         std::chrono::milliseconds gc_interval = std::chrono::seconds{60},
         std::chrono::milliseconds checkpoint_interval = std::chrono::seconds{
             60}) -> std::shared_ptr<MasterServer> {
    auto server = std::make_shared<MasterServer>(
        Passkey{}, std::move(host), std::move(state), num_threads,
        register_signals, watchdog_interval, gc_interval, checkpoint_interval);
    server->init();
    return server;
  }

  explicit MasterServer(
      Passkey, std::string host, std::shared_ptr<MasterState> state,
      std::size_t num_threads = 4, bool register_signals = true,
      std::chrono::milliseconds watchdog_interval =
          std::chrono::milliseconds{1000},
      std::chrono::milliseconds gc_interval = std::chrono::seconds{60},
      std::chrono::milliseconds checkpoint_interval = std::chrono::seconds{60});

  ~MasterServer();

  auto handle_create_file(CreateFileRPC &rpc,
                          gfs_master::CreateFileRequest &request)
      -> asio::awaitable<void>;

  auto handle_mkdir(MkdirRPC &rpc, gfs_master::MkdirRequest &request)
      -> asio::awaitable<void>;

  auto handle_delete_file(DeleteFileRPC &rpc,
                          gfs_master::DeleteFileRequest &request)
      -> asio::awaitable<void>;

  auto handle_snapshot(SnapshotRPC &rpc, gfs_master::SnapshotRequest &request)
      -> asio::awaitable<void>;

  auto handle_get_file_chunks(GetFileChunksRPC &rpc,
                              gfs_master::GetFileChunksRequest &request)
      -> asio::awaitable<void>;

  auto handle_heart_beat(HeartbeatRPC &rpc,
                         gfs_master::HeartbeatRequest &request)
      -> asio::awaitable<void>;

  auto fetch_update_version(gfs_chunkserver::UpdateChunkVersionRequest &request,
                            gfs_chunkserver::ChunkserverService::Stub *stub)
      -> asio::awaitable<std::expected<gfs_chunkserver::UpdateChunkVersionReply,
                                       grpc::Status>>;

  auto fetch_copy_chunk_local(gfs_chunkserver::CopyChunkLocalRequest &request,
                              gfs_chunkserver::ChunkserverService::Stub *stub)
      -> asio::awaitable<
          std::expected<gfs_chunkserver::CopyChunkLocalReply, grpc::Status>>;

  auto handle_get_write_lease(GetWriteLeaseRPC &rpc,
                              gfs_master::GetWriteLeaseRequest &request)
      -> asio::awaitable<void>;

  // methods
  void run();               // to start the server
  void stop();              // idempotent shutdown
  void register_handlers(); // register method in grpc
  void init();              // register handler and run scheduleRecurringTasks
  auto scheduleRecurringTasks() -> asio::awaitable<void>;
  void run_watchdog();

  [[nodiscard]] auto port() const noexcept -> int { return bound_port_; }

private:
  std::string host_;
  int bound_port_{0};
  bool register_signals_{true};
  std::chrono::milliseconds watchdog_interval_;
  std::chrono::milliseconds gc_interval_;
  std::chrono::milliseconds checkpoint_interval_;
  std::chrono::steady_clock::time_point last_gc_time_{};
  std::chrono::steady_clock::time_point last_checkpoint_time_{};
  std::atomic<bool> gc_in_flight_{false};
  std::atomic<bool> checkpoint_in_flight_{false};
  std::atomic<bool> stopped_{false};

  // master server side related
  gfs_master::MasterService::AsyncService gfs_master_service_;

  // control plane (Master handles control plane only; no data plane)
  asio::io_context control_io_context_;
  std::unique_ptr<agrpc::GrpcContext> control_grpc_context_;
  asio::executor_work_guard<asio::io_context::executor_type>
      control_work_guard_;

  // disk / WAL offload pool so oplog fsyncs never block control RPCs
  asio::thread_pool thread_pool_;

  // periodic watchdog timer (ExpireLeases + ReapDeadChunkservers)
  asio::steady_timer timer_;

  // server related
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<helper::ServerShutdown> server_shutdown_;

  // reuses HTTP/2 channels across lease grants (accessed on control context)
  std::unordered_map<std::string,
                     std::unique_ptr<gfs_chunkserver::ChunkserverService::Stub>>
      stub_cache_;

  /*
    Serializes concurrent UpdateChunkVersion fan-outs per chunk so all
    concurrent GetWriteLease callers observe the same synced version before
    talking to the Primary.
  */
  using SyncChannel =
      asio::experimental::concurrent_channel<void(boost::system::error_code)>;

  // key = chunk_handle (accessed on control context)
  std::unordered_map<std::uint64_t, std::shared_ptr<SyncChannel>>
      in_flight_syncs_;

  // Async non-blocking snapshot gate (key = normalized src_path, accessed on
  // control context only). Prevents GetWriteLease from granting a new lease
  // between RevokeLeasesForSnapshot and Snapshot without holding a blocking
  // thread_pool_ mutex across co_await.
  std::unordered_map<std::string, std::shared_ptr<SyncChannel>>
      in_flight_snapshots_;

  // master state
  std::shared_ptr<MasterState> state_;
};
} // namespace gfs
