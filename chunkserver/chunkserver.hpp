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

  auto get_or_create_stub(const std::string &endpoint)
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

  auto poll_push_data(gfs_chunkserver::DataSlice &data, std::string &endpoint,
                      gfs_chunkserver::PushHeader &header,
                      ClientStreamingPushDataRPC &rpc)
      -> asio::awaitable<std::expected<void, gfs_chunkserver::MutationStatus>>;

  auto start_heart_beats() -> asio::awaitable<void>;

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

  // hash map to map {endpoint of chunkserver -> Stub}
  std::unordered_map<std::string,
                     std::unique_ptr<gfs_chunkserver::ChunkserverService::Stub>>
      stub_cache_;
};

} // namespace gfs
