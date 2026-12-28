#include "chunkserver.hpp"
#include "common/gfs_config.hpp"
#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_chunkserver.pb.h"
#include "storage/chunk_store.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <gtest/gtest.h>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace gfs {
namespace {

using namespace std::chrono_literals;

auto MakePattern(std::size_t size, char ch) -> std::string {
  return std::string(size, ch);
}

auto ReadRawFile(const std::filesystem::path &path) -> std::string {
  std::ifstream in(path, std::ios::binary);
  if (!in.is_open()) {
    return {};
  }
  return std::string{std::istreambuf_iterator<char>(in),
                     std::istreambuf_iterator<char>()};
}

auto SendPushData(const std::string &first_hop_endpoint,
                  const gfs_chunkserver::PushHeader &header,
                  const std::string &payload, std::size_t slice_bytes = 64 * 1024)
    -> bool {
  auto channel = grpc::CreateChannel(first_hop_endpoint,
                                     grpc::InsecureChannelCredentials());
  auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);

  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);
  ctx.AddMetadata("x-gfs-push-header-bin", header.SerializeAsString());

  gfs_chunkserver::PushAck ack;
  auto writer = stub->PushData(&ctx, &ack);

  std::size_t offset = 0;
  while (offset < payload.size()) {
    const std::size_t n = std::min(slice_bytes, payload.size() - offset);
    gfs_chunkserver::DataSlice slice;
    slice.set_payload(payload.data() + offset, n);
    if (!writer->Write(slice)) {
      break;
    }
    offset += n;
  }

  writer->WritesDone();
  grpc::Status status = writer->Finish();
  return status.ok() && ack.ok();
}

auto CallUpdateVersion(const std::string &endpoint, std::uint64_t handle,
                       std::uint64_t version, bool create_if_missing,
                       bool is_primary, std::int64_t lease_ttl_ms = 60000)
    -> gfs_chunkserver::UpdateChunkVersionReply {
  auto channel =
      grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
  auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);

  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 5s);

  gfs_chunkserver::UpdateChunkVersionRequest req;
  req.set_chunk_handle(handle);
  req.set_new_version(version);
  req.set_create_if_missing(create_if_missing);
  req.set_is_primary(is_primary);
  req.set_lease_ttl_ms(lease_ttl_ms);

  gfs_chunkserver::UpdateChunkVersionReply reply;
  grpc::Status status = stub->UpdateChunkVersion(&ctx, req, &reply);
  EXPECT_TRUE(status.ok()) << status.error_message();
  return reply;
}

auto CallCommitWrite(const std::string &endpoint,
                     const gfs_chunkserver::CommitWriteRequest &req)
    -> gfs_chunkserver::CommitWriteReply {
  auto channel =
      grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
  auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);

  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);

  gfs_chunkserver::CommitWriteReply reply;
  grpc::Status status = stub->CommitWrite(&ctx, req, &reply);
  EXPECT_TRUE(status.ok()) << status.error_message();
  return reply;
}

auto CallApplyMutation(const std::string &endpoint,
                       const gfs_chunkserver::ApplyMutationRequest &req,
                       std::chrono::milliseconds timeout = 8s)
    -> gfs_chunkserver::ApplyMutationReply {
  auto channel =
      grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
  auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);

  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + timeout);

  gfs_chunkserver::ApplyMutationReply reply;
  grpc::Status status = stub->ApplyMutation(&ctx, req, &reply);
  EXPECT_TRUE(status.ok()) << status.error_message();
  return reply;
}

class MutationTest : public ::testing::Test {
protected:
  struct Node {
    std::string id;
    std::filesystem::path dir;
    std::shared_ptr<Chunkserver> server;
    std::jthread thread;
  };

  void SetUp() override {
    static std::uint64_t seq = 0;
    test_dir_ = std::filesystem::temp_directory_path() /
                ("gfs_mutation_test_" +
                 std::to_string(std::chrono::steady_clock::now()
                                    .time_since_epoch()
                                    .count()) +
                 "_" + std::to_string(seq++));
    std::filesystem::create_directories(test_dir_);
  }

  void TearDown() override {
    for (auto &n : nodes_) {
      if (n.server) {
        n.server->stop();
      }
    }
    nodes_.clear();
    std::error_code ec;
    std::filesystem::remove_all(test_dir_, ec);
  }

  void StartCluster(std::size_t count) {
    GfsConfig cfg;
    cfg.chunk_size_bytes_ = 4 * mb_1;
    cfg.checksum_block_size_bytes_ = 64 * kb_1;
    cfg.mutation_cache_max_bytes_ = 16 * mb_1;
    cfg.mutation_cache_ttl_ = 30s;
    cfg.heartbeat_interval_ = 60s;

    const std::string dummy_master = "127.0.0.1:1";
    nodes_.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      Node n;
      n.id = "cs" + std::to_string(i + 1);
      n.dir = test_dir_ / n.id;
      n.server = Chunkserver::create(n.id, "rack-" + std::to_string(i + 1),
                                     n.dir, "127.0.0.1:0", dummy_master, cfg,
                                     /*num_threads=*/2,
                                     /*register_signals=*/false);
      n.thread = std::jthread([srv = n.server]() { srv->run(); });
      nodes_.push_back(std::move(n));
    }
  }

  auto RawChunkPath(std::size_t idx, std::uint64_t handle) const
      -> std::filesystem::path {
    return nodes_[idx].dir / nodes_[idx].id / "data" /
           ("chunk_" + std::to_string(handle) + ".data");
  }

  std::filesystem::path test_dir_;
  std::vector<Node> nodes_;
};

TEST_F(MutationTest, CommitWriteEndToEndAllReplicasMatch) {
  StartCluster(3);
  constexpr std::uint64_t kHandle = 1;
  constexpr std::uint64_t kVersion = 1;

  for (std::size_t i = 0; i < 3; ++i) {
    auto r = CallUpdateVersion(nodes_[i].server->advertised_endpoint(), kHandle,
                               kVersion, /*create_if_missing=*/true,
                               /*is_primary=*/(i == 0));
    ASSERT_EQ(r.status(), gfs_chunkserver::MutationStatus::MUTATION_OK);
  }

  std::string payload;
  payload.resize(160 * kb_1 + 37);
  for (std::size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>((i * 13 + 5) & 0xFF);
  }

  gfs_chunkserver::PushHeader hdr;
  hdr.set_data_id("cw-1");
  hdr.set_total_bytes(payload.size());
  hdr.add_forward_chain(nodes_[1].server->advertised_endpoint());
  hdr.add_forward_chain(nodes_[2].server->advertised_endpoint());
  ASSERT_TRUE(SendPushData(nodes_[0].server->advertised_endpoint(), hdr, payload));

  gfs_chunkserver::CommitWriteRequest req;
  req.set_chunk_handle(kHandle);
  req.set_chunk_version(kVersion);
  req.set_data_id("cw-1");
  req.set_offset(0);
  req.set_length(payload.size());
  req.add_secondary_endpoints(nodes_[1].server->advertised_endpoint());
  req.add_secondary_endpoints(nodes_[2].server->advertised_endpoint());

  auto reply = CallCommitWrite(nodes_[0].server->advertised_endpoint(), req);
  ASSERT_EQ(reply.status(), gfs_chunkserver::MutationStatus::MUTATION_OK)
      << reply.error_message();

  for (std::size_t i = 0; i < 3; ++i) {
    EXPECT_EQ(ReadRawFile(RawChunkPath(i, kHandle)), payload)
        << "mismatch on cs" << (i + 1);
  }
}

TEST_F(MutationTest, CommitWriteRejectsNonPrimaryStaleVersionAndMissingBuffer) {
  StartCluster(2);
  constexpr std::uint64_t kHandle = 2;
  constexpr std::uint64_t kVersion = 3;

  ASSERT_EQ(CallUpdateVersion(nodes_[0].server->advertised_endpoint(), kHandle,
                              kVersion, true, true)
                .status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);
  ASSERT_EQ(CallUpdateVersion(nodes_[1].server->advertised_endpoint(), kHandle,
                              kVersion, true, false)
                .status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);

  const std::string payload = MakePattern(128, 'X');
  gfs_chunkserver::PushHeader hdr;
  hdr.set_data_id("cw-val");
  hdr.set_total_bytes(payload.size());
  hdr.add_forward_chain(nodes_[1].server->advertised_endpoint());
  ASSERT_TRUE(SendPushData(nodes_[0].server->advertised_endpoint(), hdr, payload));

  // Secondary rejects CommitWrite.
  {
    gfs_chunkserver::CommitWriteRequest req;
    req.set_chunk_handle(kHandle);
    req.set_chunk_version(kVersion);
    req.set_data_id("cw-val");
    req.set_offset(0);
    req.set_length(payload.size());
    EXPECT_EQ(CallCommitWrite(nodes_[1].server->advertised_endpoint(), req).status(),
              gfs_chunkserver::MutationStatus::NOT_LEASE_HOLDER);
  }

  // Primary rejects wrong version.
  {
    gfs_chunkserver::CommitWriteRequest req;
    req.set_chunk_handle(kHandle);
    req.set_chunk_version(kVersion - 1);
    req.set_data_id("cw-val");
    req.set_offset(0);
    req.set_length(payload.size());
    EXPECT_EQ(CallCommitWrite(nodes_[0].server->advertised_endpoint(), req).status(),
              gfs_chunkserver::MutationStatus::STALE_VERSION);
  }

  // Primary rejects missing data_id.
  {
    gfs_chunkserver::CommitWriteRequest req;
    req.set_chunk_handle(kHandle);
    req.set_chunk_version(kVersion);
    req.set_data_id("does-not-exist");
    req.set_offset(0);
    req.set_length(payload.size());
    EXPECT_EQ(CallCommitWrite(nodes_[0].server->advertised_endpoint(), req).status(),
              gfs_chunkserver::MutationStatus::BUFFER_EXPIRED);
  }
}

TEST_F(MutationTest, ApplyMutationOutOfOrderSerialsAppliedInOrder) {
  StartCluster(1);
  constexpr std::uint64_t kHandle = 7;
  constexpr std::uint64_t kVersion = 1;
  const std::string ep = nodes_[0].server->advertised_endpoint();

  ASSERT_EQ(CallUpdateVersion(ep, kHandle, kVersion, true, false).status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);

  const std::string data_a = MakePattern(64, 'A');
  const std::string data_b = MakePattern(64, 'B');
  ASSERT_TRUE(nodes_[0].server->mutation_cache()->put("id-1", data_a).has_value());
  ASSERT_TRUE(nodes_[0].server->mutation_cache()->put("id-2", data_b).has_value());

  gfs_chunkserver::ApplyMutationRequest req2;
  req2.set_op_type(gfs_chunkserver::MutationOpType::OP_WRITE);
  req2.set_chunk_handle(kHandle);
  req2.set_chunk_version(kVersion);
  req2.set_serial_number(2);
  req2.set_data_id("id-2");
  req2.set_offset(0);
  req2.set_length(data_b.size());

  gfs_chunkserver::ApplyMutationReply reply2;
  std::jthread t2([&]() { reply2 = CallApplyMutation(ep, req2); });

  // Give serial=2 time to arrive and park waiting for serial=1.
  std::this_thread::sleep_for(120ms);
  EXPECT_TRUE(ReadRawFile(RawChunkPath(0, kHandle)).empty());

  gfs_chunkserver::ApplyMutationRequest req1;
  req1.set_op_type(gfs_chunkserver::MutationOpType::OP_WRITE);
  req1.set_chunk_handle(kHandle);
  req1.set_chunk_version(kVersion);
  req1.set_serial_number(1);
  req1.set_data_id("id-1");
  req1.set_offset(0);
  req1.set_length(data_a.size());

  auto reply1 = CallApplyMutation(ep, req1);
  t2.join();

  EXPECT_EQ(reply1.status(), gfs_chunkserver::MutationStatus::MUTATION_OK);
  EXPECT_EQ(reply2.status(), gfs_chunkserver::MutationStatus::MUTATION_OK);
  // Serial 1 ('A') must have run before serial 2 ('B').
  EXPECT_EQ(ReadRawFile(RawChunkPath(0, kHandle)), data_b);
}

TEST_F(MutationTest, ApplyMutationHandlesDuplicatesAndStaleVersion) {
  StartCluster(1);
  constexpr std::uint64_t kHandle = 8;
  constexpr std::uint64_t kVersion = 2;
  const std::string ep = nodes_[0].server->advertised_endpoint();

  ASSERT_EQ(CallUpdateVersion(ep, kHandle, kVersion, true, false).status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);

  const std::string data = MakePattern(64, 'Z');
  ASSERT_TRUE(nodes_[0].server->mutation_cache()->put("dup-1", data).has_value());
  ASSERT_TRUE(nodes_[0].server->mutation_cache()->put("dup-3", data).has_value());

  gfs_chunkserver::ApplyMutationRequest req1;
  req1.set_op_type(gfs_chunkserver::MutationOpType::OP_WRITE);
  req1.set_chunk_handle(kHandle);
  req1.set_chunk_version(kVersion);
  req1.set_serial_number(1);
  req1.set_data_id("dup-1");
  req1.set_offset(0);
  req1.set_length(data.size());

  ASSERT_EQ(CallApplyMutation(ep, req1).status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);

  // Already-applied serial (< expected_serial) returns MUTATION_OK immediately.
  EXPECT_EQ(CallApplyMutation(ep, req1).status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);

  // Older chunk_version rejected as STALE_VERSION.
  req1.set_chunk_version(kVersion - 1);
  EXPECT_EQ(CallApplyMutation(ep, req1).status(),
            gfs_chunkserver::MutationStatus::STALE_VERSION);

  // Duplicate while parked in pending (serial=3 waiting for missing serial=2).
  gfs_chunkserver::ApplyMutationRequest req3;
  req3.set_op_type(gfs_chunkserver::MutationOpType::OP_WRITE);
  req3.set_chunk_handle(kHandle);
  req3.set_chunk_version(kVersion);
  req3.set_serial_number(3);
  req3.set_data_id("dup-3");
  req3.set_offset(0);
  req3.set_length(data.size());

  gfs_chunkserver::ApplyMutationReply parked_reply;
  std::jthread t_park([&]() { parked_reply = CallApplyMutation(ep, req3); });
  std::this_thread::sleep_for(100ms);

  auto dup_reply = CallApplyMutation(ep, req3);
  EXPECT_EQ(dup_reply.status(), gfs_chunkserver::MutationStatus::INVALID_ARGUMENT);

  // Unblock parked waiter with a version bump so the test finishes fast.
  ASSERT_EQ(CallUpdateVersion(ep, kHandle, kVersion + 1, false, false).status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);
  t_park.join();
  EXPECT_EQ(parked_reply.status(), gfs_chunkserver::MutationStatus::STALE_VERSION);
}

TEST_F(MutationTest, VersionBumpUnblocksPendingAndResetsSerial) {
  StartCluster(1);
  constexpr std::uint64_t kHandle = 9;
  const std::string ep = nodes_[0].server->advertised_endpoint();

  ASSERT_EQ(CallUpdateVersion(ep, kHandle, 1, true, false).status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);

  const std::string old_data = MakePattern(64, 'O');
  const std::string new_data = MakePattern(64, 'N');
  ASSERT_TRUE(nodes_[0].server->mutation_cache()->put("old", old_data).has_value());
  ASSERT_TRUE(nodes_[0].server->mutation_cache()->put("new", new_data).has_value());

  // Park v1 serial=2 waiting for v1 serial=1.
  gfs_chunkserver::ApplyMutationRequest v1_req;
  v1_req.set_op_type(gfs_chunkserver::MutationOpType::OP_WRITE);
  v1_req.set_chunk_handle(kHandle);
  v1_req.set_chunk_version(1);
  v1_req.set_serial_number(2);
  v1_req.set_data_id("old");
  v1_req.set_offset(0);
  v1_req.set_length(old_data.size());

  gfs_chunkserver::ApplyMutationReply v1_reply;
  const auto start = std::chrono::steady_clock::now();
  std::jthread t_old([&]() { v1_reply = CallApplyMutation(ep, v1_req); });

  std::this_thread::sleep_for(120ms);
  ASSERT_EQ(CallUpdateVersion(ep, kHandle, 2, false, false).status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);
  t_old.join();

  const auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_EQ(v1_reply.status(), gfs_chunkserver::MutationStatus::STALE_VERSION);
  EXPECT_LT(elapsed, 2s); // Unblocked immediately, not after 5s timeout.

  // New lease at v2 starts again at serial=1 and must succeed.
  gfs_chunkserver::ApplyMutationRequest v2_req;
  v2_req.set_op_type(gfs_chunkserver::MutationOpType::OP_WRITE);
  v2_req.set_chunk_handle(kHandle);
  v2_req.set_chunk_version(2);
  v2_req.set_serial_number(1);
  v2_req.set_data_id("new");
  v2_req.set_offset(0);
  v2_req.set_length(new_data.size());

  EXPECT_EQ(CallApplyMutation(ep, v2_req).status(),
            gfs_chunkserver::MutationStatus::MUTATION_OK);
  EXPECT_EQ(ReadRawFile(RawChunkPath(0, kHandle)), new_data);
}

} // namespace
} // namespace gfs
