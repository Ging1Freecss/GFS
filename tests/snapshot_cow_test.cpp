#include "chunkserver.hpp"
#include "common/gfs_config.hpp"
#include "gfs_client.hpp"
#include "master_server.hpp"
#include "master_state.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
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
    out[i] = static_cast<char>((i * 37u + seed) & 0xFFu);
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

class SnapshotCowTest : public ::testing::Test {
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
                ("gfs_snapshot_cow_test_" +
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
    master_dir_ = test_dir_ / "master";
    master_state_ = std::make_shared<MasterState>(master_dir_, cfg);
    master_server_ =
        MasterServer::create("127.0.0.1:0", master_state_, /*num_threads=*/2,
                             /*register_signals=*/false, 100ms);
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

    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (master_state_->AliveServerCount() < num_chunkservers &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(20ms);
    }
    ASSERT_EQ(master_state_->AliveServerCount(), num_chunkservers);
  }

  auto DefaultConfig() const -> GfsConfig {
    GfsConfig cfg{256 * kb_1, 64 * kb_1};
    cfg.mutation_cache_max_bytes_ = 16 * mb_1;
    cfg.mutation_cache_ttl_ = 30s;
    cfg.heartbeat_interval_ = 150ms;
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

  auto GetChunkHandle(const std::string &path, std::uint64_t chunk_index = 0)
      -> std::uint64_t {
    gfs_master::GetFileChunksRequest req;
    req.set_path(path);
    req.set_start_chunk_index(chunk_index);
    req.set_count(1);
    auto reply = master_state_->GetFileChunks(req);
    EXPECT_EQ(reply.status(), gfs_master::MasterStatus::MASTER_OK);
    EXPECT_EQ(reply.chunks_size(), 1);
    return reply.chunks(0).chunk_handle();
  }

  std::filesystem::path test_dir_;
  std::filesystem::path master_dir_;
  std::shared_ptr<MasterState> master_state_;
  std::shared_ptr<MasterServer> master_server_;
  std::jthread master_thread_;
  std::string master_endpoint_;
  std::vector<ChunkNode> nodes_;
};

TEST_F(SnapshotCowTest, CachedLeaseWriteIsFencedAndTriggersCow) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient client{master_endpoint_, cfg};
  ASSERT_TRUE(client.mkdir("/snap").has_value());
  ASSERT_TRUE(client.create_file("/snap/src", 3).has_value());

  const std::string data_v1 = MakePattern(150 * kb_1, 11);
  ASSERT_TRUE(client.write("/snap/src", 0, data_v1).has_value());

  // Confirm client still has the pre-snapshot lease cached.
  ASSERT_TRUE(client.get_cached_lease("/snap/src", 0).has_value());
  const std::uint64_t orig_handle = GetChunkHandle("/snap/src", 0);

  // Snapshot shares the exact same chunk handle initially (zero data copy).
  auto snap_res = client.snapshot("/snap/src", "/snap/dst");
  ASSERT_TRUE(snap_res.has_value()) << snap_res.error().message;
  EXPECT_EQ(GetChunkHandle("/snap/src", 0), orig_handle);
  EXPECT_EQ(GetChunkHandle("/snap/dst", 0), orig_handle);

  // Writing with the same client (holding the cached pre-snapshot lease) must
  // be fenced, refresh from Master, trigger Copy-on-Write, and succeed on a
  // brand-new chunk handle.
  const std::string data_v2 = MakePattern(150 * kb_1, 77);
  auto write_res = client.write("/snap/src", 0, data_v2);
  ASSERT_TRUE(write_res.has_value()) << write_res.error().message;

  const std::uint64_t new_src_handle = GetChunkHandle("/snap/src", 0);
  const std::uint64_t dst_handle = GetChunkHandle("/snap/dst", 0);
  EXPECT_EQ(dst_handle, orig_handle);
  EXPECT_NE(new_src_handle, orig_handle);

  auto src_read = client.read("/snap/src", 0, data_v2.size());
  ASSERT_TRUE(src_read.has_value()) << src_read.error().message;
  EXPECT_EQ(*src_read, data_v2);

  auto dst_read = client.read("/snap/dst", 0, data_v1.size());
  ASSERT_TRUE(dst_read.has_value()) << dst_read.error().message;
  EXPECT_EQ(*dst_read, data_v1);

  // Verify raw disk isolation on all 3 replicas.
  for (const auto &node : nodes_) {
    EXPECT_EQ(ReadRawFile(ChunkDataPath(node, orig_handle)), data_v1);
    EXPECT_EQ(ReadRawFile(ChunkDataPath(node, new_src_handle)), data_v2);
  }
}

TEST_F(SnapshotCowTest, DeleteIsolationPreservesSharedSnapshotData) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient client{master_endpoint_, cfg};
  ASSERT_TRUE(client.mkdir("/snap").has_value());
  ASSERT_TRUE(client.create_file("/snap/del_src", 3).has_value());

  // 1.5 * CHUNK_SIZE = 384 KB across chunks 0 and 1.
  const std::string orig = MakePattern(384 * kb_1, 23);
  ASSERT_TRUE(client.write("/snap/del_src", 0, orig).has_value());
  ASSERT_TRUE(client.snapshot("/snap/del_src", "/snap/del_dst").has_value());

  const std::uint64_t h0 = GetChunkHandle("/snap/del_dst", 0);
  const std::uint64_t h1 = GetChunkHandle("/snap/del_dst", 1);

  ASSERT_TRUE(client.delete_file("/snap/del_src").has_value());
  // Source is gone from the live namespace.
  EXPECT_FALSE(client.read("/snap/del_src", 0, 16).has_value());

  // Force hidden-file GC past the 72h retention window; shared chunks must
  // survive because /snap/del_dst still holds a reference (ref_count 2 -> 1).
  auto gc_res = master_state_->GarbageCollectHiddenFiles(
      std::chrono::system_clock::now() + std::chrono::hours{73});
  ASSERT_TRUE(gc_res.has_value());
  EXPECT_EQ(*gc_res, 1u);

  auto dst_read = client.read("/snap/del_dst", 0, orig.size());
  ASSERT_TRUE(dst_read.has_value()) << dst_read.error().message;
  EXPECT_EQ(*dst_read, orig);

  // Now that ref_count is back to 1, writing to /snap/del_dst should NOT need
  // to allocate a new chunk handle.
  const std::string patch = MakePattern(64 * kb_1, 91);
  ASSERT_TRUE(client.write("/snap/del_dst", 0, patch).has_value());
  EXPECT_EQ(GetChunkHandle("/snap/del_dst", 0), h0);
  EXPECT_EQ(GetChunkHandle("/snap/del_dst", 1), h1);
}

TEST_F(SnapshotCowTest, ConcurrentCowWritersIsolateSourceAndSnapshots) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient setup{master_endpoint_, cfg};
  ASSERT_TRUE(setup.mkdir("/snap").has_value());
  ASSERT_TRUE(setup.create_file("/snap/conc_src", 3).has_value());

  const std::string init_data = MakePattern(128 * kb_1, 5);
  ASSERT_TRUE(setup.write("/snap/conc_src", 0, init_data).has_value());
  const std::uint64_t init_handle = GetChunkHandle("/snap/conc_src", 0);

  // Recursive 3-way snapshot sharing init_handle (ref_count == 3).
  ASSERT_TRUE(setup.snapshot("/snap/conc_src", "/snap/conc_dst").has_value());
  ASSERT_TRUE(setup.snapshot("/snap/conc_dst", "/snap/conc_dst2").has_value());

  const std::string src_data = MakePattern(128 * kb_1, 41);
  const std::string dst_data = MakePattern(128 * kb_1, 83);
  std::expected<void, ClientError> r1, r2;

  {
    std::jthread t1([&]() {
      GfsClient w1{master_endpoint_, cfg};
      r1 = w1.write("/snap/conc_src", 0, src_data);
    });
    std::jthread t2([&]() {
      GfsClient w2{master_endpoint_, cfg};
      r2 = w2.write("/snap/conc_dst", 0, dst_data);
    });
  }

  ASSERT_TRUE(r1.has_value()) << r1.error().message;
  ASSERT_TRUE(r2.has_value()) << r2.error().message;

  const std::uint64_t h_src = GetChunkHandle("/snap/conc_src", 0);
  const std::uint64_t h_dst = GetChunkHandle("/snap/conc_dst", 0);
  const std::uint64_t h_dst2 = GetChunkHandle("/snap/conc_dst2", 0);

  // All 3 files must now point to distinct chunk handles.
  EXPECT_EQ(h_dst2, init_handle);
  EXPECT_NE(h_src, init_handle);
  EXPECT_NE(h_dst, init_handle);
  EXPECT_NE(h_src, h_dst);

  auto read_src = setup.read("/snap/conc_src", 0, src_data.size());
  auto read_dst = setup.read("/snap/conc_dst", 0, dst_data.size());
  auto read_dst2 = setup.read("/snap/conc_dst2", 0, init_data.size());
  ASSERT_TRUE(read_src.has_value()) << read_src.error().message;
  ASSERT_TRUE(read_dst.has_value()) << read_dst.error().message;
  ASSERT_TRUE(read_dst2.has_value()) << read_dst2.error().message;
  EXPECT_EQ(*read_src, src_data);
  EXPECT_EQ(*read_dst, dst_data);
  EXPECT_EQ(*read_dst2, init_data);
}

TEST_F(SnapshotCowTest, MasterRestartRecoversSnapshotAndCowState) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  const std::string before_snap = MakePattern(128 * kb_1, 13);
  const std::string after_snap = MakePattern(128 * kb_1, 61);
  std::uint64_t orig_handle = 0;
  std::uint64_t cow_handle = 0;

  {
    GfsClient client{master_endpoint_, cfg};
    ASSERT_TRUE(client.mkdir("/snap").has_value());
    ASSERT_TRUE(client.create_file("/snap/rec_src", 3).has_value());
    ASSERT_TRUE(client.write("/snap/rec_src", 0, before_snap).has_value());
    orig_handle = GetChunkHandle("/snap/rec_src", 0);

    ASSERT_TRUE(client.snapshot("/snap/rec_src", "/snap/rec_dst").has_value());
    ASSERT_TRUE(client.write("/snap/rec_src", 0, after_snap).has_value());
    cow_handle = GetChunkHandle("/snap/rec_src", 0);
    ASSERT_NE(cow_handle, orig_handle);
    client.stop();
  }

  // Restart Master from the same state directory (OpLog + recovery).
  master_server_->stop();
  master_server_.reset();
  master_state_.reset();

  master_state_ = std::make_shared<MasterState>(master_dir_, cfg);
  ASSERT_TRUE(master_state_->Recover().has_value());
  master_server_ =
      MasterServer::create(master_endpoint_, master_state_, /*num_threads=*/2,
                           /*register_signals=*/false, 100ms);
  master_thread_ = std::jthread([srv = master_server_]() { srv->run(); });

  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (master_state_->AliveServerCount() < 3 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(20ms);
  }
  ASSERT_EQ(master_state_->AliveServerCount(), 3u);

  // Give chunkservers a heartbeat cycle to finish full report.
  std::this_thread::sleep_for(300ms);

  GfsClient after_client{master_endpoint_, cfg};
  EXPECT_EQ(GetChunkHandle("/snap/rec_src", 0), cow_handle);
  EXPECT_EQ(GetChunkHandle("/snap/rec_dst", 0), orig_handle);

  auto src_read = after_client.read("/snap/rec_src", 0, after_snap.size());
  auto dst_read = after_client.read("/snap/rec_dst", 0, before_snap.size());
  ASSERT_TRUE(src_read.has_value()) << src_read.error().message;
  ASSERT_TRUE(dst_read.has_value()) << dst_read.error().message;
  EXPECT_EQ(*src_read, after_snap);
  EXPECT_EQ(*dst_read, before_snap);

  // Taking another snapshot and writing after recovery must still CoW cleanly.
  ASSERT_TRUE(
      after_client.snapshot("/snap/rec_dst", "/snap/rec_dst2").has_value());
  const std::string dst2_data = MakePattern(128 * kb_1, 109);
  ASSERT_TRUE(after_client.write("/snap/rec_dst2", 0, dst2_data).has_value());
  EXPECT_NE(GetChunkHandle("/snap/rec_dst2", 0), orig_handle);

  auto dst2_read = after_client.read("/snap/rec_dst2", 0, dst2_data.size());
  auto dst_still = after_client.read("/snap/rec_dst", 0, before_snap.size());
  ASSERT_TRUE(dst2_read.has_value()) << dst2_read.error().message;
  ASSERT_TRUE(dst_still.has_value()) << dst_still.error().message;
  EXPECT_EQ(*dst2_read, dst2_data);
  EXPECT_EQ(*dst_still, before_snap);
}

} // namespace
} // namespace gfs
