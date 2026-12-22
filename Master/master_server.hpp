#pragma once

#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_master.grpc.pb.h"
#include "master_state.hpp"
#include "server_shutdown.hpp"
#include <agrpc/detail/forward.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>
#include <boost/asio/experimental/channel_error.hpp>
#include <boost/asio/experimental/concurrent_channel.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <chrono>
#include <memory>
#include <thread>
namespace gfs {

namespace asio = boost::asio;

class MasterServer : public std::enable_shared_from_this<MasterServer> {
public:
  using CreateFileRPC = agrpc::ServerRPC<
      &gfs_master::MasterService::AsyncService::RequestCreateFile>;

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

public:
  static auto create(std::string &&host, std::shared_ptr<MasterState> state,
                     std::size_t num_threads = 4)
      -> std::shared_ptr<MasterServer> {
    auto server = std::make_shared<MasterServer>(Passkey{}, std::move(host),
                                                 std::move(state), num_threads);
    return server;
  }

  explicit MasterServer(Passkey, std::string &&host,
                        std::shared_ptr<MasterState> state,
                        std::size_t num_threads = 4);

  auto handle_create_file(CreateFileRPC &rpc,
                          gfs_master::CreateFileRequest &request)
      -> asio::awaitable<void>;

  // methods
  void run();               // to start the server
  void register_handlers(); // register method in grpc
  void init();              // register handler and run scheduleRecurringTasks
  auto scheduleRecurringTasks() -> asio::awaitable<void>;

  void run_watchdog();

private:
  std::string host_;

  // master server side replated
  gfs_master::MasterService::AsyncService gfs_master_service_;

  // master state related
  asio::io_context control_io_context_;
  std::unique_ptr<agrpc::GrpcContext> control_grpc_context_;
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type>
      control_work_guard_;

  // dedicated for data stream
  asio::io_context data_io_context_;
  std::unique_ptr<agrpc::GrpcContext> data_grpc_context_;
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type>
      data_work_guard_;
  std::jthread data_thread_;

  // disk io
  asio::thread_pool thread_pool_;

  // run to check heartbeats
  boost::asio::steady_timer timer_;

  // server related
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<helper::ServerShutdown> server_shutdown_;

  // (reuses HTTP/2 channels across lease grants
  std::unordered_map<std::string,
                     std::unique_ptr<gfs_chunkserver::ChunkserverService::Stub>>
      stub_cache_;

  /*
    very important for getting write lease, if one client got write lease on a
    chunk, then other client on that same chunk need to have the same version,

    now to update chunk_version in chunk_server we have send the data to them,
    in the mean time, other client can also call PrepareWriteLease now
    in the master state we get update chunk_version with the lease to all
    client, but we need to update it in chunk_server, but all the client calling
    at the same time will cause issue so we just call using the first client
    getting need_to_sync = true
  */
  using SyncChannel =
      asio::experimental::concurrent_channel<void(boost::system::error_code)>;

  // RAII wrapper used before calling update chunk version in chunk server
  // struct SyncGuard {
  //   std::shared_ptr<MasterServer> self;
  //   std::uint64_t chunk_handle;
  //   std::shared_ptr<SyncChannel> ch;
  //   ~SyncGuard() {
  //     self->in_flight_syncs_.erase(chunk_handle);
  //     ch->close(); // wakes ALL pending waiters with channel_closed
  //   }
  // };

  std::unordered_map<std::uint64_t, std::shared_ptr<SyncChannel>>
      in_flight_syncs_;

  // master state
  std::shared_ptr<MasterState> state_;

  // cancellation signal from heartbeat to other coroutine
  std::shared_ptr<boost::asio::cancellation_signal> signal_;

  // time intervals
  static constexpr std::chrono::milliseconds heart_beat_interval{2000};
  static constexpr std::chrono::milliseconds recurring_task_interval{1000};
};
} // namespace gfs