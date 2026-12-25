#include "chunkserver.hpp"
#include "common/gfs_config.hpp"
#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_master.grpc.pb.h"
#include "master_server.hpp"
#include "master_state.hpp"
#include "storage/chunk_store.hpp"

#include <chrono>
#include <filesystem>
#include <functional>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <gtest/gtest.h>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

namespace gfs {
namespace {

using namespace std::chrono_literals;

auto WaitUntil(std::function<bool()> pred,
               std::chrono::milliseconds timeout = 5000ms,
               std::chrono::milliseconds poll = 25ms) -> bool {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(poll);
  }
  return pred();
}

auto ReadPersistedVersion(const std::string &server_id,
                          const std::filesystem::path &dir,
                          const GfsConfig &cfg, std::uint64_t handle)
    -> std::optional<std::uint64_t> {
  ChunkStore store(server_id, dir, cfg);
  for (const auto &c : store.list_chunks()) {
    if (c.chunk_handle == handle) {
      return c.chunk_version;
    }
  }
  return std::nullopt;
}

class ControlLoopTest : public ::testing::Test {
protected:
  void SetUp() override {
    static std::uint64_t seq = 0;
    test_dir_ = std::filesystem::temp_directory_path() /
                ("gfs_control_loop_test_" +
                 std::to_string(std::chrono::steady_clock::now()
                                    .time_since_epoch()
                                    .count()) +
                 "_" + std::to_string(seq++));
    std::filesystem::create_directories(test_dir_);
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(test_dir_, ec);
  }

  std::filesystem::path test_dir_;
};

TEST_F(ControlLoopTest, LeasesVersionBumpsAndStaleReplicaGC) {
  GfsConfig cfg;
  cfg.chunk_size_bytes_ = 256 * kb_1;
  cfg.checksum_block_size_bytes_ = 64 * kb_1;
  cfg.lease_timeout_ = 1500ms;
  cfg.heartbeat_interval_ = 150ms;
  cfg.dead_server_timeout_ = 900ms;
  cfg.replication_factor_ = 3;

  auto master_state = std::make_shared<MasterState>(test_dir_ / "master", cfg);
  auto master_server = MasterServer::create("127.0.0.1:0", master_state,
                                            /*num_threads=*/2,
                                            /*register_signals=*/false,
                                            /*watchdog_interval=*/150ms);
  std::jthread master_thread([master_server]() { master_server->run(); });
  const std::string master_ep =
      "127.0.0.1:" + std::to_string(master_server->port());

  struct Node {
    std::string id;
    std::string rack;
    std::filesystem::path dir;
    std::shared_ptr<Chunkserver> server;
    std::jthread thread;
  };

  std::vector<Node> nodes;
  nodes.reserve(3);
  struct ClusterGuard {
    std::shared_ptr<MasterServer> &master;
    std::vector<Node> &nodes;
    ~ClusterGuard() {
      for (auto &n : nodes) {
        if (n.server) {
          n.server->stop();
        }
      }
      if (master) {
        master->stop();
      }
    }
  } guard{master_server, nodes};

  for (int i = 0; i < 3; ++i) {
    Node n;
    n.id = "cs" + std::to_string(i + 1);
    n.rack = "rack-" + std::to_string(i + 1);
    n.dir = test_dir_ / n.id;
    n.server = Chunkserver::create(n.id, n.rack, n.dir, "127.0.0.1:0",
                                   master_ep, cfg, /*num_threads=*/2,
                                   /*register_signals=*/false);
    n.thread = std::jthread([srv = n.server]() { srv->run(); });
    nodes.push_back(std::move(n));
  }

  ASSERT_TRUE(
      WaitUntil([&]() { return master_state->AliveServerCount() == 3; }));

  auto master_stub = gfs_master::MasterService::NewStub(
      grpc::CreateChannel(master_ep, grpc::InsecureChannelCredentials()));

  // 1. Create parent directory + file & acquire first lease -> all 3 persist v = 1.
  ASSERT_TRUE(master_state->Mkdir("/data").has_value());
  {
    grpc::ClientContext ctx;
    gfs_master::CreateFileRequest req;
    req.set_path("/data/test.log");
    req.set_replication_factor(3);
    gfs_master::CreateFileReply reply;
    ASSERT_TRUE(master_stub->CreateFile(&ctx, req, &reply).ok());
    ASSERT_EQ(reply.status(), gfs_master::MASTER_OK);
  }

  // Missing chunk with create_if_missing = false returns MASTER_NOT_FOUND.
  {
    grpc::ClientContext ctx;
    gfs_master::GetWriteLeaseRequest req;
    req.set_path("/data/test.log");
    req.set_chunk_index(5);
    req.set_create_if_missing(false);
    gfs_master::GetWriteLeaseReply reply;
    ASSERT_TRUE(master_stub->GetWriteLease(&ctx, req, &reply).ok());
    EXPECT_EQ(reply.status(), gfs_master::MASTER_INVALID_PATH);
  }

  gfs_master::GetWriteLeaseReply lease1;
  {
    grpc::ClientContext ctx;
    gfs_master::GetWriteLeaseRequest req;
    req.set_path("/data/test.log");
    req.set_chunk_index(0);
    req.set_create_if_missing(true);
    ASSERT_TRUE(master_stub->GetWriteLease(&ctx, req, &lease1).ok());
    ASSERT_EQ(lease1.status(), gfs_master::MASTER_OK);
  }

  const std::uint64_t handle = lease1.chunk_handle();
  EXPECT_EQ(lease1.chunk_version(), 1U);
  EXPECT_EQ(lease1.secondary_endpoint_size(), 2);

  for (const auto &n : nodes) {
    auto v = ReadPersistedVersion(n.id, n.dir, cfg, handle);
    ASSERT_TRUE(v.has_value()) << "Missing chunk on " << n.id;
    EXPECT_EQ(*v, 1U) << "Wrong version on " << n.id;
    ChunkStore s(n.id, n.dir, cfg);
    EXPECT_TRUE(std::filesystem::exists(s.get_data_file_path(handle)));
    EXPECT_EQ(std::filesystem::file_size(s.get_data_file_path(handle)), 0U);
  }

  // Direct UpdateChunkVersion for nonexistent handle with create_if_missing=false.
  {
    auto cs_stub = gfs_chunkserver::ChunkserverService::NewStub(
        grpc::CreateChannel(nodes[0].server->advertised_endpoint(),
                            grpc::InsecureChannelCredentials()));
    grpc::ClientContext ctx;
    gfs_chunkserver::UpdateChunkVersionRequest req;
    req.set_chunk_handle(999999);
    req.set_new_version(2);
    req.set_create_if_missing(false);
    gfs_chunkserver::UpdateChunkVersionReply reply;
    ASSERT_TRUE(cs_stub->UpdateChunkVersion(&ctx, req, &reply).ok());
    EXPECT_EQ(reply.status(), gfs_chunkserver::CHUNK_NOT_FOUND);
  }

  // 2. Active lease reuse stays on v = 1 and same Primary.
  {
    grpc::ClientContext ctx;
    gfs_master::GetWriteLeaseRequest req;
    req.set_path("/data/test.log");
    req.set_chunk_index(0);
    req.set_create_if_missing(false);
    gfs_master::GetWriteLeaseReply lease_reuse;
    ASSERT_TRUE(master_stub->GetWriteLease(&ctx, req, &lease_reuse).ok());
    ASSERT_EQ(lease_reuse.status(), gfs_master::MASTER_OK);
    EXPECT_EQ(lease_reuse.chunk_version(), 1U);
    EXPECT_EQ(lease_reuse.primary_endpoint(), lease1.primary_endpoint());
  }

  // 3. Wait for lease expiry -> next lease bumps to v = 2 on all 3.
  std::this_thread::sleep_for(cfg.lease_timeout_ + 350ms);

  gfs_master::GetWriteLeaseReply lease2;
  {
    grpc::ClientContext ctx;
    gfs_master::GetWriteLeaseRequest req;
    req.set_path("/data/test.log");
    req.set_chunk_index(0);
    req.set_create_if_missing(false);
    ASSERT_TRUE(master_stub->GetWriteLease(&ctx, req, &lease2).ok());
    ASSERT_EQ(lease2.status(), gfs_master::MASTER_OK);
  }
  EXPECT_EQ(lease2.chunk_version(), 2U);
  EXPECT_EQ(lease2.secondary_endpoint_size(), 2);

  for (const auto &n : nodes) {
    auto v = ReadPersistedVersion(n.id, n.dir, cfg, handle);
    ASSERT_TRUE(v.has_value()) << "Missing chunk on " << n.id;
    EXPECT_EQ(*v, 2U) << "Wrong version on " << n.id;
  }

  // 4. Stop cs3 (keep its disk!), wait for dead reaping + lease expiry,
  //    then request a new lease -> v = 3 on cs1 & cs2 only.
  const std::string cs3_old_ep = nodes[2].server->advertised_endpoint();
  nodes[2].server->stop();
  nodes[2].thread.join();
  nodes[2].server.reset();

  std::this_thread::sleep_for(
      std::max(cfg.dead_server_timeout_, cfg.lease_timeout_) + 400ms);
  ASSERT_EQ(master_state->AliveServerCount(), 2U);

  gfs_master::GetWriteLeaseReply lease3;
  {
    grpc::ClientContext ctx;
    gfs_master::GetWriteLeaseRequest req;
    req.set_path("/data/test.log");
    req.set_chunk_index(0);
    req.set_create_if_missing(false);
    ASSERT_TRUE(master_stub->GetWriteLease(&ctx, req, &lease3).ok());
    ASSERT_EQ(lease3.status(), gfs_master::MASTER_OK);
  }
  EXPECT_EQ(lease3.chunk_version(), 3U);
  EXPECT_EQ(lease3.secondary_endpoint_size(), 1);
  EXPECT_NE(lease3.primary_endpoint(), cs3_old_ep);
  EXPECT_NE(lease3.secondary_endpoint(0), cs3_old_ep);

  EXPECT_EQ(ReadPersistedVersion(nodes[0].id, nodes[0].dir, cfg, handle), 3U);
  EXPECT_EQ(ReadPersistedVersion(nodes[1].id, nodes[1].dir, cfg, handle), 3U);
  EXPECT_EQ(ReadPersistedVersion(nodes[2].id, nodes[2].dir, cfg, handle), 2U);

  // 5. Restart cs3 on its existing directory -> Master flags stale v = 2
  //    and tells cs3 to delete the chunk via HeartbeatReply.
  nodes[2].server = Chunkserver::create(nodes[2].id, nodes[2].rack,
                                        nodes[2].dir, "127.0.0.1:0", master_ep,
                                        cfg, /*num_threads=*/2,
                                        /*register_signals=*/false);
  nodes[2].thread = std::jthread([srv = nodes[2].server]() { srv->run(); });

  ChunkStore cs3_check(nodes[2].id, nodes[2].dir, cfg);
  const auto cs3_data_path = cs3_check.get_data_file_path(handle);
  const auto cs3_meta_path = cs3_check.get_meta_file_path(handle);

  ASSERT_TRUE(WaitUntil([&]() {
    return !std::filesystem::exists(cs3_data_path) &&
           !std::filesystem::exists(cs3_meta_path);
  })) << "Expected cs3 to delete stale chunk "
      << handle;

  // Master's GetFileChunks must list only cs1 and cs2.
  {
    grpc::ClientContext ctx;
    gfs_master::GetFileChunksRequest req;
    req.set_path("/data/test.log");
    req.set_start_chunk_index(0);
    req.set_count(1);
    gfs_master::GetFileChunksReply reply;
    ASSERT_TRUE(master_stub->GetFileChunks(&ctx, req, &reply).ok());
    ASSERT_EQ(reply.status(), gfs_master::MASTER_OK);
    ASSERT_EQ(reply.chunks_size(), 1);
    EXPECT_EQ(reply.chunks(0).chunk_version(), 3U);

    std::unordered_set<std::string> eps(
        reply.chunks(0).replica_endpoints().begin(),
        reply.chunks(0).replica_endpoints().end());
    EXPECT_EQ(eps.size(), 2U);
    EXPECT_TRUE(eps.contains(nodes[0].server->advertised_endpoint()));
    EXPECT_TRUE(eps.contains(nodes[1].server->advertised_endpoint()));
    EXPECT_FALSE(eps.contains(nodes[2].server->advertised_endpoint()));
  }

  // Clean shutdown: Chunkservers first, then Master.
  for (auto &n : nodes) {
    if (n.server) {
      n.server->stop();
    }
  }
  master_server->stop();
}

} // namespace
} // namespace gfs
