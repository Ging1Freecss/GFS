#include "chunkserver.hpp"
#include "common/gfs_config.hpp"
#include "gfs_chunkserver.grpc.pb.h"
#include "gfs_chunkserver.pb.h"
#include "storage/chunk_store.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace gfs {
namespace {

using namespace std::chrono_literals;

struct PushResult {
  grpc::Status status;
  gfs_chunkserver::PushAck ack;
};

auto MakePatternPayload(std::size_t size, std::uint8_t seed) -> std::string {
  std::string out;
  out.resize(size);
  for (std::size_t i = 0; i < size; ++i) {
    out[i] = static_cast<char>((i * 31 + seed) & 0xFF);
  }
  return out;
}

auto SendPushData(const std::string &first_hop_endpoint,
                  const gfs_chunkserver::PushHeader *header,
                  const std::string &raw_header_override,
                  const std::string &payload, std::size_t slice_bytes = 64 * 1024,
                  std::chrono::milliseconds timeout = 10000ms) -> PushResult {
  auto channel = grpc::CreateChannel(first_hop_endpoint,
                                     grpc::InsecureChannelCredentials());
  auto stub = gfs_chunkserver::ChunkserverService::NewStub(channel);

  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + timeout);

  if (header != nullptr) {
    ctx.AddMetadata("x-gfs-push-header-bin", header->SerializeAsString());
  } else if (!raw_header_override.empty()) {
    ctx.AddMetadata("x-gfs-push-header-bin", raw_header_override);
  }

  PushResult result;
  auto writer = stub->PushData(&ctx, &result.ack);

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
  result.status = writer->Finish();
  return result;
}

class PushDataTest : public ::testing::Test {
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
                ("gfs_push_data_test_" +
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

  void StartCluster(std::size_t count, const GfsConfig &cfg) {
    // Use an unused localhost port for Master; PushData doesn't need Master.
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

  auto DefaultTestConfig() const -> GfsConfig {
    GfsConfig cfg;
    cfg.chunk_size_bytes_ = 4 * mb_1;
    cfg.checksum_block_size_bytes_ = 64 * kb_1;
    cfg.mutation_cache_max_bytes_ = 16 * mb_1;
    cfg.mutation_cache_ttl_ = 30s;
    cfg.heartbeat_interval_ = 60s;
    return cfg;
  }

  std::filesystem::path test_dir_;
  std::vector<Node> nodes_;
};

TEST_F(PushDataTest, SingleHopTailStoresExactPayload) {
  const GfsConfig cfg = DefaultTestConfig();
  StartCluster(1, cfg);

  const std::string payload = MakePatternPayload(200 * kb_1 + 123, 7);
  gfs_chunkserver::PushHeader hdr;
  hdr.set_data_id("single-1");
  hdr.set_total_bytes(payload.size());

  auto res =
      SendPushData(nodes_[0].server->advertised_endpoint(), &hdr, "", payload);
  ASSERT_TRUE(res.status.ok()) << res.status.error_message();
  ASSERT_TRUE(res.ack.ok()) << res.ack.error_message();

  auto cached = nodes_[0].server->mutation_cache()->get("single-1");
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(cached.value()->data_, payload);

  // PushData must never touch disk (ChunkStore).
  ChunkStore store(nodes_[0].id, nodes_[0].dir, cfg);
  EXPECT_TRUE(store.list_chunks().empty());
}

TEST_F(PushDataTest, ThreeNodePipelineBuffersOnAllReplicas) {
  const GfsConfig cfg = DefaultTestConfig();
  StartCluster(3, cfg);

  const std::string payload = MakePatternPayload(1 * mb_1 + 123, 19);
  gfs_chunkserver::PushHeader hdr;
  hdr.set_data_id("pipe-1");
  hdr.set_total_bytes(payload.size());
  hdr.add_forward_chain(nodes_[1].server->advertised_endpoint());
  hdr.add_forward_chain(nodes_[2].server->advertised_endpoint());

  auto res =
      SendPushData(nodes_[0].server->advertised_endpoint(), &hdr, "", payload);
  ASSERT_TRUE(res.status.ok()) << res.status.error_message();
  ASSERT_TRUE(res.ack.ok()) << res.ack.error_message();

  for (const auto &n : nodes_) {
    auto cached = n.server->mutation_cache()->get("pipe-1");
    ASSERT_TRUE(cached.has_value()) << "missing on " << n.id;
    EXPECT_EQ(cached.value()->data_, payload) << "mismatch on " << n.id;

    ChunkStore store(n.id, n.dir, cfg);
    EXPECT_TRUE(store.list_chunks().empty()) << "unexpected disk write on " << n.id;
  }
}

TEST_F(PushDataTest, MissingAndMalformedHeaderRejected) {
  StartCluster(1, DefaultTestConfig());
  const std::string payload = MakePatternPayload(1024, 3);

  auto missing = SendPushData(nodes_[0].server->advertised_endpoint(), nullptr,
                              "", payload);
  EXPECT_EQ(missing.status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);

  auto malformed = SendPushData(nodes_[0].server->advertised_endpoint(),
                                nullptr, "\xff\xff\x01\x02", payload);
  EXPECT_EQ(malformed.status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_EQ(nodes_[0].server->mutation_cache()->size(), 0u);
}

TEST_F(PushDataTest, OversizedTruncatedAndOverflowRejected) {
  GfsConfig cfg = DefaultTestConfig();
  cfg.mutation_cache_max_bytes_ = 512 * kb_1;
  StartCluster(3, cfg);

  // Oversized upfront (header.total_bytes > mutation_cache_max_bytes_).
  {
    gfs_chunkserver::PushHeader hdr;
    hdr.set_data_id("too-big");
    hdr.set_total_bytes(cfg.mutation_cache_max_bytes_ + 1);
    auto res = SendPushData(nodes_[0].server->advertised_endpoint(), &hdr, "",
                            "x");
    EXPECT_EQ(res.status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  }

  // Truncated single-hop stream.
  {
    const std::string partial = MakePatternPayload(100, 1);
    gfs_chunkserver::PushHeader hdr;
    hdr.set_data_id("trunc-tail");
    hdr.set_total_bytes(500);
    auto res = SendPushData(nodes_[0].server->advertised_endpoint(), &hdr, "",
                            partial);
    EXPECT_EQ(res.status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  }

  // Truncated 3-node pipeline stream.
  {
    const std::string partial = MakePatternPayload(100, 2);
    gfs_chunkserver::PushHeader hdr;
    hdr.set_data_id("trunc-pipe");
    hdr.set_total_bytes(500);
    hdr.add_forward_chain(nodes_[1].server->advertised_endpoint());
    hdr.add_forward_chain(nodes_[2].server->advertised_endpoint());
    auto res = SendPushData(nodes_[0].server->advertised_endpoint(), &hdr, "",
                            partial);
    EXPECT_EQ(res.status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  }

  // Overflow 3-node pipeline stream.
  {
    const std::string extra = MakePatternPayload(600, 5);
    gfs_chunkserver::PushHeader hdr;
    hdr.set_data_id("overflow-pipe");
    hdr.set_total_bytes(500);
    hdr.add_forward_chain(nodes_[1].server->advertised_endpoint());
    hdr.add_forward_chain(nodes_[2].server->advertised_endpoint());
    auto res = SendPushData(nodes_[0].server->advertised_endpoint(), &hdr, "",
                            extra);
    EXPECT_EQ(res.status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  }

  for (const auto &n : nodes_) {
    EXPECT_EQ(n.server->mutation_cache()->size(), 0u) << "leak on " << n.id;
  }
}

TEST_F(PushDataTest, TailDownFailsFastWithoutCaching) {
  StartCluster(3, DefaultTestConfig());

  const std::string s3_ep = nodes_[2].server->advertised_endpoint();
  nodes_[2].server->stop();

  const std::string payload = MakePatternPayload(512 * kb_1, 42);
  gfs_chunkserver::PushHeader hdr;
  hdr.set_data_id("tail-down");
  hdr.set_total_bytes(payload.size());
  hdr.add_forward_chain(nodes_[1].server->advertised_endpoint());
  hdr.add_forward_chain(s3_ep);

  auto res = SendPushData(nodes_[0].server->advertised_endpoint(), &hdr, "",
                          payload, 64 * kb_1, 5000ms);
  EXPECT_TRUE(!res.status.ok() || !res.ack.ok());
  EXPECT_EQ(nodes_[0].server->mutation_cache()->size(), 0u);
  EXPECT_EQ(nodes_[1].server->mutation_cache()->size(), 0u);
}

TEST_F(PushDataTest, ConcurrentMultiplexedPipelines) {
  StartCluster(3, DefaultTestConfig());

  constexpr int kStreams = 4;
  std::vector<std::string> payloads;
  std::vector<PushResult> results(kStreams);
  payloads.reserve(kStreams);
  for (int i = 0; i < kStreams; ++i) {
    payloads.push_back(MakePatternPayload(512 * kb_1 + i * 77, i + 10));
  }

  {
    std::vector<std::jthread> threads;
    threads.reserve(kStreams);
    for (int i = 0; i < kStreams; ++i) {
      threads.emplace_back([&, i]() {
        gfs_chunkserver::PushHeader hdr;
        hdr.set_data_id("multi-" + std::to_string(i));
        hdr.set_total_bytes(payloads[i].size());

        // Alternate chain direction across streams.
        if (i % 2 == 0) {
          hdr.add_forward_chain(nodes_[1].server->advertised_endpoint());
          hdr.add_forward_chain(nodes_[2].server->advertised_endpoint());
          results[i] = SendPushData(nodes_[0].server->advertised_endpoint(),
                                    &hdr, "", payloads[i]);
        } else {
          hdr.add_forward_chain(nodes_[1].server->advertised_endpoint());
          hdr.add_forward_chain(nodes_[0].server->advertised_endpoint());
          results[i] = SendPushData(nodes_[2].server->advertised_endpoint(),
                                    &hdr, "", payloads[i]);
        }
      });
    }
  }

  for (int i = 0; i < kStreams; ++i) {
    ASSERT_TRUE(results[i].status.ok())
        << "stream " << i << ": " << results[i].status.error_message();
    ASSERT_TRUE(results[i].ack.ok())
        << "stream " << i << ": " << results[i].ack.error_message();

    const std::string id = "multi-" + std::to_string(i);
    for (const auto &n : nodes_) {
      auto cached = n.server->mutation_cache()->get(id);
      ASSERT_TRUE(cached.has_value()) << id << " missing on " << n.id;
      EXPECT_EQ(cached.value()->data_, payloads[i])
          << id << " mismatch on " << n.id;
    }
  }
}

} // namespace
} // namespace gfs
