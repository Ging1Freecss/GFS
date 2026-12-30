#include "chunkserver.hpp"
#include "common/gfs_config.hpp"
#include "gfs_client.hpp"
#include "master_server.hpp"
#include "master_state.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace gfs {
namespace {

using namespace std::chrono_literals;

auto MakePattern(std::size_t size, std::uint8_t seed) -> std::string {
  std::string out(size, '\0');
  for (std::size_t i = 0; i < size; ++i) {
    out[i] = static_cast<char>((i * 31u + seed) & 0xFFu);
  }
  return out;
}

auto ReadRawFile(const std::filesystem::path &path) -> std::string {
  std::ifstream in(path, std::ios::binary);
  if (!in.is_open()) {
    return {};
  }
  return std::string{std::istreambuf_iterator<char>(in),
                     std::istreambuf_iterator<char>()};
}

class WriteReadEndToEndTest : public ::testing::Test {
protected:
  struct ChunkNode {
    std::string id;
    std::filesystem::path dir;
    std::shared_ptr<Chunkserver> server;
    std::jthread thread;
  };

  void SetUp() override {
    static std::uint64_t seq = 0;
    test_dir_ = std::filesystem::temp_directory_path() /
                ("gfs_write_read_test_" +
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
    if (master_server_) {
      master_server_->stop();
      master_server_.reset();
    }
    std::error_code ec;
    std::filesystem::remove_all(test_dir_, ec);
  }

  void StartCluster(std::size_t num_chunkservers, const GfsConfig &cfg) {
    master_state_ = std::make_shared<MasterState>(test_dir_ / "master", cfg);
    master_server_ =
        MasterServer::create("127.0.0.1:0", master_state_, /*num_threads=*/2,
                             /*register_signals=*/false, 200ms);
    master_thread_ = std::jthread([srv = master_server_]() { srv->run(); });
    master_endpoint_ =
        "127.0.0.1:" + std::to_string(master_server_->port());

    nodes_.reserve(num_chunkservers);
    for (std::size_t i = 0; i < num_chunkservers; ++i) {
      ChunkNode n;
      n.id = "cs" + std::to_string(i + 1);
      n.dir = test_dir_ / n.id;
      n.server = Chunkserver::create(
          n.id, "rack-" + std::to_string(i + 1), n.dir, "127.0.0.1:0",
          master_endpoint_, cfg, /*num_threads=*/2,
          /*register_signals=*/false);
      n.thread = std::jthread([srv = n.server]() { srv->run(); });
      nodes_.push_back(std::move(n));
    }

    // Wait for chunkservers to register with Master via initial heartbeat.
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (master_state_->AliveServerCount() < num_chunkservers &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(20ms);
    }
    ASSERT_EQ(master_state_->AliveServerCount(), num_chunkservers);
    ASSERT_TRUE(master_state_->Mkdir("/test").has_value());
  }

  auto DefaultConfig() const -> GfsConfig {
    GfsConfig cfg;
    cfg.chunk_size_bytes_ = 256 * kb_1;
    cfg.checksum_block_size_bytes_ = 64 * kb_1;
    cfg.mutation_cache_max_bytes_ = 16 * mb_1;
    cfg.mutation_cache_ttl_ = 30s;
    cfg.heartbeat_interval_ = 200ms;
    cfg.lease_timeout_ = 5s;
    cfg.dead_server_timeout_ = 10s;
    cfg.replication_factor_ = 3;
    return cfg;
  }

  auto ChunkDataPath(const ChunkNode &node, std::uint64_t handle) const
      -> std::filesystem::path {
    return node.dir / node.id / "data" /
           ("chunk_" + std::to_string(handle) + ".data");
  }

  std::filesystem::path test_dir_;
  std::shared_ptr<MasterState> master_state_;
  std::shared_ptr<MasterServer> master_server_;
  std::jthread master_thread_;
  std::string master_endpoint_;
  std::vector<ChunkNode> nodes_;
};

TEST_F(WriteReadEndToEndTest, MultiChunkWriteAndReadRoundTrip) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient client{master_endpoint_, cfg};
  ASSERT_TRUE(client.create_file("/test/multi", 3).has_value());

  // 2.5 * CHUNK_SIZE = 640 KB across chunks 0, 1, and half of 2.
  const std::string payload = MakePattern(cfg.chunk_size_bytes_ * 2 +
                                              cfg.chunk_size_bytes_ / 2,
                                          17);
  auto write_res = client.write("/test/multi", 0, payload);
  ASSERT_TRUE(write_res.has_value()) << write_res.error().message;

  auto read_res = client.read("/test/multi", 0, payload.size());
  ASSERT_TRUE(read_res.has_value()) << read_res.error().message;
  EXPECT_EQ(*read_res, payload);

  // Non-aligned cross-boundary overwrite straddling chunk 0 and chunk 1.
  const std::string patch = MakePattern(200 * kb_1, 99);
  const std::uint64_t patch_offset = 150 * kb_1;
  auto patch_res = client.write("/test/multi", patch_offset, patch);
  ASSERT_TRUE(patch_res.has_value()) << patch_res.error().message;

  std::string expected = payload;
  expected.replace(patch_offset, patch.size(), patch);

  auto read_after = client.read("/test/multi", 0, expected.size());
  ASSERT_TRUE(read_after.has_value()) << read_after.error().message;
  EXPECT_EQ(*read_after, expected);
}

TEST_F(WriteReadEndToEndTest, FiveConcurrentWritersLeaveConsistentReplicas) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient setup_client{master_endpoint_, cfg};
  ASSERT_TRUE(setup_client.create_file("/test/concurrent", 3).has_value());
  // Pre-allocate chunk 0 so all 5 writers contend on the exact same chunk.
  const std::string init(128 * kb_1, '\0');
  ASSERT_TRUE(setup_client.write("/test/concurrent", 0, init).has_value());

  auto lease_opt = setup_client.get_cached_lease("/test/concurrent", 0);
  ASSERT_TRUE(lease_opt.has_value());
  const std::uint64_t handle = lease_opt->chunk_handle;

  constexpr int kWriters = 5;
  constexpr int kIterations = 4;
  std::vector<std::expected<void, ClientError>> outcomes(kWriters);

  {
    std::vector<std::jthread> threads;
    threads.reserve(kWriters);
    for (int w = 0; w < kWriters; ++w) {
      threads.emplace_back([&, w]() {
        GfsClient writer{master_endpoint_, cfg};
        const std::string data =
            MakePattern(128 * kb_1, static_cast<std::uint8_t>(w * 37 + 1));
        for (int it = 0; it < kIterations; ++it) {
          const std::uint64_t off =
              static_cast<std::uint64_t>((it % 2) * 16) * kb_1;
          auto res = writer.write("/test/concurrent", off, data);
          if (!res) {
            outcomes[w] = res;
            return;
          }
        }
        outcomes[w] = {};
      });
    }
  }

  for (int w = 0; w < kWriters; ++w) {
    ASSERT_TRUE(outcomes[w].has_value())
        << "writer " << w << " failed: " << outcomes[w].error().message;
  }

  const std::string cs1 = ReadRawFile(ChunkDataPath(nodes_[0], handle));
  const std::string cs2 = ReadRawFile(ChunkDataPath(nodes_[1], handle));
  const std::string cs3 = ReadRawFile(ChunkDataPath(nodes_[2], handle));

  ASSERT_FALSE(cs1.empty());
  EXPECT_EQ(cs1.size(), cs2.size());
  EXPECT_EQ(cs2.size(), cs3.size());
  EXPECT_EQ(cs1, cs2);
  EXPECT_EQ(cs2, cs3);

  auto read_res = setup_client.read("/test/concurrent", 0, cs1.size());
  ASSERT_TRUE(read_res.has_value()) << read_res.error().message;
  EXPECT_EQ(*read_res, cs1);
}

TEST_F(WriteReadEndToEndTest, CorruptedReplicaTriggersReadFailover) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient client{master_endpoint_, cfg};
  ASSERT_TRUE(client.create_file("/test/failover", 3).has_value());

  const std::string payload = MakePattern(128 * kb_1, 55);
  ASSERT_TRUE(client.write("/test/failover", 0, payload).has_value());

  auto lease_opt = client.get_cached_lease("/test/failover", 0);
  ASSERT_TRUE(lease_opt.has_value());
  const std::uint64_t handle = lease_opt->chunk_handle;

  // Flip 1 byte in cs1's raw chunk data file to simulate silent bitrot.
  const auto path = ChunkDataPath(nodes_[0], handle);
  {
    std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(f.is_open());
    char b = 0;
    f.seekg(10);
    f.read(&b, 1);
    b = static_cast<char>(b ^ 0xFF);
    f.seekp(10);
    f.write(&b, 1);
    f.flush();
  }

  auto read_res = client.read("/test/failover", 0, payload.size());
  ASSERT_TRUE(read_res.has_value()) << read_res.error().message;
  EXPECT_EQ(*read_res, payload);
}

TEST_F(WriteReadEndToEndTest, LeaseRenewalKeepsSameChunkVersion) {
  GfsConfig cfg = DefaultConfig();
  cfg.lease_timeout_ = 2s;
  cfg.heartbeat_interval_ = 200ms;
  StartCluster(3, cfg);

  GfsClient client{master_endpoint_, cfg};
  ASSERT_TRUE(client.create_file("/test/lease", 3).has_value());

  const std::string payload = MakePattern(16 * kb_1, 3);
  ASSERT_TRUE(client.write("/test/lease", 0, payload).has_value());
  auto initial_lease = client.get_cached_lease("/test/lease", 0);
  ASSERT_TRUE(initial_lease.has_value());
  const std::uint64_t initial_version = initial_lease->chunk_version;

  // Keep writing periodically past lease_timeout_ (3.0s > 2.0s).
  // Heartbeats should extend the lease so chunk_version does not bump.
  for (int i = 0; i < 6; ++i) {
    std::this_thread::sleep_for(500ms);
    const std::string next =
        MakePattern(16 * kb_1, static_cast<std::uint8_t>(i + 10));
    auto res = client.write("/test/lease", 0, next);
    ASSERT_TRUE(res.has_value()) << res.error().message;
  }

  client.invalidate_lease("/test/lease", 0);
  const std::string final_data = MakePattern(16 * kb_1, 99);
  ASSERT_TRUE(client.write("/test/lease", 0, final_data).has_value());
  auto final_lease = client.get_cached_lease("/test/lease", 0);
  ASSERT_TRUE(final_lease.has_value());
  EXPECT_EQ(final_lease->chunk_version, initial_version);
}

TEST_F(WriteReadEndToEndTest, FreshClientReadPrefetchesAndHandlesNonZeroOffset) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient writer{master_endpoint_, cfg};
  ASSERT_TRUE(writer.create_file("/test/fresh", 3).has_value());

  // 3.5 * CHUNK_SIZE = 896 KB across chunks 0, 1, 2, and half of 3.
  const std::string payload = MakePattern(
      cfg.chunk_size_bytes_ * 3 + cfg.chunk_size_bytes_ / 2, 77);
  auto write_res = writer.write("/test/fresh", 0, payload);
  ASSERT_TRUE(write_res.has_value()) << write_res.error().message;

  // Brand-new client with completely empty read_cache_ and lease_cache_.
  GfsClient reader{master_endpoint_, cfg};
  const std::uint64_t read_offset = 100 * kb_1;
  const std::uint64_t read_length = 700 * kb_1;
  auto read_res = reader.read("/test/fresh", read_offset, read_length);
  ASSERT_TRUE(read_res.has_value()) << read_res.error().message;
  EXPECT_EQ(*read_res, payload.substr(read_offset, read_length));

  // Verify read_cache_ was populated across all 4 chunks.
  for (std::uint64_t idx = 0; idx < 4; ++idx) {
    EXPECT_TRUE(reader.get_cached_read_location("/test/fresh", idx).has_value())
        << "expected chunk " << idx << " in read_cache_";
  }
}

TEST_F(WriteReadEndToEndTest, StaleReadCacheRefreshesAfterVersionBump) {
  GfsConfig cfg = DefaultConfig();
  cfg.lease_timeout_ = 1s;
  cfg.heartbeat_interval_ = 150ms;
  StartCluster(3, cfg);

  GfsClient reader{master_endpoint_, cfg};
  ASSERT_TRUE(reader.create_file("/test/stale_read", 3).has_value());

  const std::string v1_data = MakePattern(64 * kb_1, 11);
  ASSERT_TRUE(reader.write("/test/stale_read", 0, v1_data).has_value());
  auto r1 = reader.read("/test/stale_read", 0, v1_data.size());
  ASSERT_TRUE(r1.has_value()) << r1.error().message;
  EXPECT_EQ(*r1, v1_data);

  auto cached_v1 = reader.get_cached_read_location("/test/stale_read", 0);
  ASSERT_TRUE(cached_v1.has_value());
  const std::uint64_t old_version = cached_v1->chunk_version;

  // Let the lease expire so the next write bumps chunk_version.
  std::this_thread::sleep_for(1400ms);

  GfsClient writer{master_endpoint_, cfg};
  const std::string v2_data = MakePattern(64 * kb_1, 222);
  ASSERT_TRUE(writer.write("/test/stale_read", 0, v2_data).has_value());

  // Reader still holds stale v1 in read_cache_; must refresh and return v2.
  auto r2 = reader.read("/test/stale_read", 0, v2_data.size());
  ASSERT_TRUE(r2.has_value()) << r2.error().message;
  EXPECT_EQ(*r2, v2_data);

  auto cached_v2 = reader.get_cached_read_location("/test/stale_read", 0);
  ASSERT_TRUE(cached_v2.has_value());
  EXPECT_GT(cached_v2->chunk_version, old_version);
}

} // namespace
} // namespace gfs
