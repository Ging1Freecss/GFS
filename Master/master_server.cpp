
#include "master_server.hpp"
#include "gfs_master.pb.h"
#include "helper.hpp"

#include <agrpc/register_awaitable_rpc_handler.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/thread_pool.hpp>
#include <chrono>
#include <grpcpp/server_builder.h>

namespace gfs {
MasterServer::MasterServer(Passkey, std::string &&host,
                           std::shared_ptr<MasterState> state,
                           std::size_t num_threads)
    : host_(std::move(host)), state_(state), thread_pool_(num_threads),
      control_work_guard_(boost::asio::make_work_guard(control_io_context_)),
      data_work_guard_(boost::asio::make_work_guard(data_io_context_)),
      timer_(control_io_context_) {

  grpc::ServerBuilder builder_;

  control_grpc_context_ =
      std::make_unique<agrpc::GrpcContext>(builder_.AddCompletionQueue());
  data_grpc_context_ =
      std::make_unique<agrpc::GrpcContext>(builder_.AddCompletionQueue());

  control_grpc_context_->work_started();
  data_grpc_context_->work_started();

  builder_.AddListeningPort(host_, grpc::InsecureServerCredentials());
  builder_.RegisterService(&gfs_master_service_);

  server_ = builder_.BuildAndStart();

  if (!server_) {
    throw std::runtime_error("Failed to start gRPC server on " + host_);
  }

  server_shutdown_ = std::make_unique<helper::ServerShutdown>(
      *server_, *control_grpc_context_, &control_io_context_);
}

void MasterServer::init() {
  register_handlers();
  boost::asio::co_spawn(
      timer_.get_executor(),
      [self = shared_from_this()]() -> boost::asio::awaitable<void> {
        co_await self->scheduleRecurringTasks();
      },
      asio::detached);
}

void MasterServer::register_handlers() {
  agrpc::register_awaitable_rpc_handler<CreateFileRPC>(
      *control_grpc_context_, gfs_master_service_,
      [self = shared_from_this()](
          CreateFileRPC &rpc,
          gfs_master::CreateFileRequest &request) -> asio::awaitable<void> {

      },
      helper::RethrowFirstArg{});
}

void MasterServer::run_watchdog() {
  auto now = std::chrono::steady_clock::now();

  if (state_) {
    state_->ReapDeadChunkservers(now);
    state_->ExpireLeases(now);
  }
}

auto MasterServer::scheduleRecurringTasks() -> asio::awaitable<void> {
  while (true) {
    run_watchdog();
    timer_.expires_after(recurring_task_interval);

    boost::system::error_code ec;
    co_await timer_.async_wait(
        boost::asio::redirect_error(boost::asio::use_awaitable, ec));
    if (ec) {
      co_return;
    }
  }
}

auto MasterServer::handle_create_file(CreateFileRPC &rpc,
                                      gfs_master::CreateFileRequest &request)
    -> asio::awaitable<void> {

  gfs_master::CreateFileReply reply;
  if (request.mutable_path() == nullptr) {

    reply.set_status(gfs_master::MasterStatus::MASTER_INVALID_PATH);
    reply.set_error_message("request data is not valid");
    co_await rpc.finish(reply, grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                            "request failed to validate"));
    co_return;
  }
  std::filesystem::path path_{*request.mutable_path()};
  auto res = state_->CreateFile(path_, request.replication_factor());

  if (!res) {
    reply.set_status(res.error());
    reply.set_error_message("CreateFile failed");
    co_await rpc.finish(reply, grpc::Status::CANCELLED);
    co_return;
  }

  reply.set_status(gfs_master::MasterStatus::MASTER_OK);
  co_await rpc.finish(reply, grpc::Status::OK);
  co_return;
}

} // namespace gfs