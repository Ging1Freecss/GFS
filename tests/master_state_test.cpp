#include "master_state.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <gtest/gtest.h>
#include <string>
#include <unordered_set>
#include <vector>

namespace gfs {
namespace {

class MasterStateTest : public ::testing::Test {
protected:
  std::filesystem::path test_dir_;

  void SetUp() override {
    const auto *info = ::testing::UnitTest::GetInstance()->current_test_info();
    const auto unique_suffix = std::to_string(
        std::chrono::steady_clock::now().time_since_epoch().count());
    test_dir_ = std::filesystem::temp_directory_path() /
                (std::string("gfs_master_state_test_") + info->name() + "_" +
                 unique_suffix);
    std::filesystem::create_directories(test_dir_);
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(test_dir_, ec);
  }

  static void RegisterServer(MasterState &state, const std::string &id,
                             const std::string &endpoint,
                             const std::string &rack,
                             std::uint64_t disk_free_bytes,
                             std::chrono::steady_clock::time_point now) {
    gfs_master::HeartbeatRequest hb;
    hb.set_server_id(id);
    hb.set_endpoint(endpoint);
    hb.set_rack_id(rack);
    hb.set_disk_free_bytes(disk_free_bytes);
    hb.set_is_full_report(true);
    auto reply = state.ProcessHeartbeat(hb, now);
    EXPECT_TRUE(reply.acknowledges());
  }
};

TEST_F(MasterStateTest, CreateFileMkdirAndGetFileChunks) {
  MasterState state(test_dir_);
  const auto t0 = std::chrono::steady_clock::now();

  ASSERT_TRUE(state.Mkdir("/data/logs").has_value());
  ASSERT_TRUE(state.CreateFile("/data/logs/app.log", 3).has_value());

  // Duplicate file and missing parent errors.
  auto dup = state.CreateFile("/data/logs/app.log", 3);
  ASSERT_FALSE(dup.has_value());
  EXPECT_EQ(dup.error(), gfs_master::MASTER_ALREADY_EXISTS);

  auto missing_parent = state.CreateFile("/missing/file.txt", 3);
  ASSERT_FALSE(missing_parent.has_value());
  EXPECT_EQ(missing_parent.error(), gfs_master::MASTER_NOT_FOUND);

  // Allocation fails without enough live chunkservers.
  gfs_master::GetWriteLeaseRequest lease_req;
  lease_req.set_path("/data/logs/app.log");
  lease_req.set_chunk_index(0);
  lease_req.set_create_if_missing(true);
  auto no_servers = state.PrepareWriteLease(lease_req, t0);
  ASSERT_FALSE(no_servers.has_value());
  EXPECT_EQ(no_servers.error().status(), gfs_master::MASTER_NO_CHUNKSERVERS);

  // Register 3 servers across 3 racks and allocate chunks 0 and 1.
  RegisterServer(state, "s1", "127.0.0.1:5001", "rack-1", 1000, t0);
  RegisterServer(state, "s2", "127.0.0.1:5002", "rack-2", 1000, t0);
  RegisterServer(state, "s3", "127.0.0.1:5003", "rack-3", 1000, t0);

  auto l0 = state.PrepareWriteLease(lease_req, t0);
  ASSERT_TRUE(l0.has_value());
  EXPECT_TRUE(l0->chunk_newly_allocated);
  EXPECT_TRUE(l0->needs_version_sync);
  EXPECT_EQ(l0->reply.chunk_version(), 1U);
  EXPECT_EQ(l0->reply.secondary_endpoint_size(), 2);

  lease_req.set_chunk_index(1);
  auto l1 = state.PrepareWriteLease(lease_req, t0);
  ASSERT_TRUE(l1.has_value());
  EXPECT_NE(l1->reply.chunk_handle(), l0->reply.chunk_handle());

  // Sparse chunk index beyond size() is rejected.
  lease_req.set_chunk_index(5);
  auto sparse = state.PrepareWriteLease(lease_req, t0);
  ASSERT_FALSE(sparse.has_value());
  EXPECT_EQ(sparse.error().status(), gfs_master::MASTER_INVALID_PATH);

  // Read path returns both chunks and all 3 live endpoints each.
  gfs_master::GetFileChunksRequest get_req;
  get_req.set_path("/data/logs/app.log");
  get_req.set_start_chunk_index(0);
  get_req.set_count(10);
  auto get_reply = state.GetFileChunks(get_req);
  EXPECT_EQ(get_reply.status(), gfs_master::MASTER_OK);
  ASSERT_EQ(get_reply.chunks_size(), 2);
  EXPECT_EQ(get_reply.chunks(0).chunk_handle(), l0->reply.chunk_handle());
  EXPECT_EQ(get_reply.chunks(0).replica_endpoints_size(), 3);
  EXPECT_EQ(get_reply.chunks(1).chunk_handle(), l1->reply.chunk_handle());
  EXPECT_EQ(get_reply.chunks(1).replica_endpoints_size(), 3);
}

TEST_F(MasterStateTest, RackDiversePlacementAndSingleRackFallback) {
  const auto t0 = std::chrono::steady_clock::now();

  // Case 1: 4 servers on 3 racks -> Pass 1 picks 1 per distinct rack.
  {
    auto dir = test_dir_ / "multi_rack";
    MasterState state(dir);
    RegisterServer(state, "s1a", "ep1", "rack-1", 10000, t0);
    RegisterServer(state, "s1b", "ep2", "rack-1", 9000, t0);
    RegisterServer(state, "s2", "ep3", "rack-2", 5000, t0);
    RegisterServer(state, "s3", "ep4", "rack-3", 4000, t0);

    ASSERT_TRUE(state.CreateFile("/f", 3).has_value());
    gfs_master::GetWriteLeaseRequest req;
    req.set_path("/f");
    req.set_chunk_index(0);
    req.set_create_if_missing(true);
    auto res = state.PrepareWriteLease(req, t0);
    ASSERT_TRUE(res.has_value());

    std::unordered_set<std::string> eps;
    eps.insert(res->reply.primary_endpoint());
    for (const auto &ep : res->reply.secondary_endpoint()) {
      eps.insert(ep);
    }
    EXPECT_EQ(eps.size(), 3U);
    EXPECT_TRUE(eps.contains("ep1"));
    EXPECT_TRUE(eps.contains("ep3"));
    EXPECT_TRUE(eps.contains("ep4"));
    EXPECT_FALSE(eps.contains("ep2"));
  }

  // Case 2: 3 servers on 1 rack -> Pass 2 fallback picks all 3.
  {
    auto dir = test_dir_ / "single_rack";
    MasterState state(dir);
    RegisterServer(state, "s1", "ep1", "rack-1", 1000, t0);
    RegisterServer(state, "s2", "ep2", "rack-1", 2000, t0);
    RegisterServer(state, "s3", "ep3", "rack-1", 3000, t0);

    ASSERT_TRUE(state.CreateFile("/f", 3).has_value());
    gfs_master::GetWriteLeaseRequest req;
    req.set_path("/f");
    req.set_chunk_index(0);
    req.set_create_if_missing(true);
    auto res = state.PrepareWriteLease(req, t0);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res->reply.secondary_endpoint_size(), 2);
  }
}

TEST_F(MasterStateTest, LeaseReuseExpiryReapingAndHeartbeatReconciliation) {
  GfsConfig cfg;
  cfg.lease_timeout_ = std::chrono::seconds{60};
  cfg.dead_server_timeout_ = std::chrono::seconds{10};
  MasterState state(test_dir_, cfg);

  const auto t0 = std::chrono::steady_clock::now();
  RegisterServer(state, "s1", "ep1", "rack-1", 1000, t0);
  RegisterServer(state, "s2", "ep2", "rack-2", 1000, t0);
  ASSERT_TRUE(state.CreateFile("/f", 2).has_value());

  gfs_master::GetWriteLeaseRequest req;
  req.set_path("/f");
  req.set_chunk_index(0);
  req.set_create_if_missing(true);

  auto grant1 = state.PrepareWriteLease(req, t0);
  ASSERT_TRUE(grant1.has_value());
  EXPECT_TRUE(grant1->needs_version_sync);
  EXPECT_EQ(grant1->reply.chunk_version(), 1U);
  const std::uint64_t handle = grant1->reply.chunk_handle();
  const std::string primary_ep = grant1->reply.primary_endpoint();
  const std::string primary_id = (primary_ep == "ep1") ? "s1" : "s2";
  const std::string other_id = (primary_id == "s1") ? "s2" : "s1";

  // Active lease is reused without bumping version.
  req.set_create_if_missing(false);
  auto grant2 = state.PrepareWriteLease(req, t0 + std::chrono::seconds{5});
  ASSERT_TRUE(grant2.has_value());
  EXPECT_FALSE(grant2->needs_version_sync);
  EXPECT_EQ(grant2->reply.chunk_version(), 1U);
  EXPECT_EQ(grant2->reply.primary_endpoint(), primary_ep);

  // Lease extension via Heartbeat extends expiry past t0 + 60s.
  gfs_master::HeartbeatRequest ext_hb;
  ext_hb.set_server_id(primary_id);
  ext_hb.set_endpoint(primary_ep);
  ext_hb.set_rack_id(primary_id == "s1" ? "rack-1" : "rack-2");
  ext_hb.set_disk_free_bytes(1000);
  ext_hb.add_lease_extend_handles(handle);
  auto ext_reply = state.ProcessHeartbeat(ext_hb, t0 + std::chrono::seconds{30});
  ASSERT_EQ(ext_reply.extended_lease_handles_size(), 1);
  EXPECT_EQ(ext_reply.extended_lease_handles(0), handle);

  // At t0 + 65s lease is still active (extended to t0 + 90s).
  state.ExpireLeases(t0 + std::chrono::seconds{65});
  auto grant3 = state.PrepareWriteLease(req, t0 + std::chrono::seconds{65});
  ASSERT_TRUE(grant3.has_value());
  EXPECT_FALSE(grant3->needs_version_sync);

  // At t0 + 95s lease expires; next grant bumps version 1 -> 2.
  state.ExpireLeases(t0 + std::chrono::seconds{95});
  auto grant4 = state.PrepareWriteLease(req, t0 + std::chrono::seconds{95});
  ASSERT_TRUE(grant4.has_value());
  EXPECT_TRUE(grant4->needs_version_sync);
  EXPECT_EQ(grant4->reply.chunk_version(), 2U);

  // Keep other_id alive at t0 + 110s while primary times out -> reap dead.
  RegisterServer(state, other_id, other_id == "s1" ? "ep1" : "ep2",
                 other_id == "s1" ? "rack-1" : "rack-2", 1000,
                 t0 + std::chrono::seconds{110});
  state.ReapDeadChunkservers(t0 + std::chrono::seconds{110});

  const std::string dead_id =
      (grant4->reply.primary_endpoint() == "ep1") ? "s1" : "s2";
  // If grant4 happened to pick other_id, ensure primary_id times out cleanly:
  if (dead_id == other_id) {
    // Re-heartbeat dead_id so we test reaping the current lease holder.
    RegisterServer(state, primary_id, primary_ep,
                   primary_id == "s1" ? "rack-1" : "rack-2", 1000,
                   t0 + std::chrono::seconds{125});
    state.ReapDeadChunkservers(t0 + std::chrono::seconds{125});
  }

  auto grant5 = state.PrepareWriteLease(req, t0 + std::chrono::seconds{126});
  ASSERT_TRUE(grant5.has_value());
  EXPECT_TRUE(grant5->needs_version_sync);
  EXPECT_EQ(grant5->reply.chunk_version(), 3U);

  // Dead server reconnecting with stale v=1 gets delete_chunk_handles.
  gfs_master::HeartbeatRequest stale_hb;
  stale_hb.set_server_id("s1");
  stale_hb.set_endpoint("ep1");
  stale_hb.set_rack_id("rack-1");
  stale_hb.set_disk_free_bytes(1000);
  stale_hb.set_is_full_report(true);
  auto *cr = stale_hb.add_chunks();
  cr->set_chunk_handle(handle);
  cr->set_chunk_version(1);
  auto stale_reply =
      state.ProcessHeartbeat(stale_hb, t0 + std::chrono::seconds{127});
  ASSERT_EQ(stale_reply.delete_chunk_handles_size(), 1);
  EXPECT_EQ(stale_reply.delete_chunk_handles(0), handle);
}

TEST_F(MasterStateTest, SnapshotRefCountingDeleteAndGarbageCollection) {
  GfsConfig cfg;
  cfg.hidden_file_retention_ = std::chrono::hours{72};
  MasterState state(test_dir_, cfg);

  const auto steady_t0 = std::chrono::steady_clock::now();
  const auto sys_t0 = std::chrono::system_clock::now();

  RegisterServer(state, "s1", "ep1", "rack-1", 1000, steady_t0);
  ASSERT_TRUE(state.Mkdir("/src").has_value());
  ASSERT_TRUE(state.Mkdir("/snap").has_value());
  ASSERT_TRUE(state.CreateFile("/src/data", 1).has_value());

  gfs_master::GetWriteLeaseRequest wreq;
  wreq.set_path("/src/data");
  wreq.set_chunk_index(0);
  wreq.set_create_if_missing(true);
  auto lease = state.PrepareWriteLease(wreq, steady_t0);
  ASSERT_TRUE(lease.has_value());
  const std::uint64_t handle = lease->reply.chunk_handle();

  // Snapshot increments ref_count_ to 2.
  ASSERT_TRUE(state.Snapshot("/src/data", "/snap/data").has_value());

  // Soft delete /src/data.
  ASSERT_TRUE(state.DeleteFile("/src/data", sys_t0).has_value());

  // Before retention expires: nothing GC'd.
  auto gc0 = state.GarbageCollectHiddenFiles(sys_t0 + std::chrono::hours{1});
  ASSERT_TRUE(gc0.has_value());
  EXPECT_EQ(*gc0, 0U);

  // After retention expires: /src/data is erased, ref_count_ drops 2 -> 1.
  auto gc1 = state.GarbageCollectHiddenFiles(sys_t0 + std::chrono::hours{73});
  ASSERT_TRUE(gc1.has_value());
  EXPECT_EQ(*gc1, 1U);

  // /snap/data still owns the chunk!
  gfs_master::GetFileChunksRequest greq;
  greq.set_path("/snap/data");
  greq.set_start_chunk_index(0);
  greq.set_count(5);
  auto greply = state.GetFileChunks(greq);
  EXPECT_EQ(greply.status(), gfs_master::MASTER_OK);
  ASSERT_EQ(greply.chunks_size(), 1);
  EXPECT_EQ(greply.chunks(0).chunk_handle(), handle);

  // Delete /snap/data and GC -> ref_count_ drops 1 -> 0 -> chunk erased.
  ASSERT_TRUE(
      state.DeleteFile("/snap/data", sys_t0 + std::chrono::hours{74}).has_value());
  auto gc2 = state.GarbageCollectHiddenFiles(sys_t0 + std::chrono::hours{150});
  ASSERT_TRUE(gc2.has_value());
  EXPECT_EQ(*gc2, 1U);

  // Next Heartbeat reporting handle receives delete_chunk_handles.
  gfs_master::HeartbeatRequest hb;
  hb.set_server_id("s1");
  hb.set_endpoint("ep1");
  hb.set_rack_id("rack-1");
  hb.set_disk_free_bytes(1000);
  auto *cr = hb.add_chunks();
  cr->set_chunk_handle(handle);
  cr->set_chunk_version(1);
  auto hb_reply = state.ProcessHeartbeat(hb, steady_t0 + std::chrono::seconds{5});
  ASSERT_EQ(hb_reply.delete_chunk_handles_size(), 1);
  EXPECT_EQ(hb_reply.delete_chunk_handles(0), handle);
}

TEST_F(MasterStateTest, CheckpointAndCrashRecoveryPreservesAllState) {
  const auto steady_t0 = std::chrono::steady_clock::now();
  const auto sys_t0 = std::chrono::system_clock::now();
  std::uint64_t handle0 = 0;
  std::uint64_t handle1 = 0;

  {
    MasterState state(test_dir_);
    RegisterServer(state, "s1", "ep1", "rack-1", 1000, steady_t0);
    ASSERT_TRUE(state.Mkdir("/dir").has_value());
    ASSERT_TRUE(state.CreateFile("/dir/a", 1).has_value());

    gfs_master::GetWriteLeaseRequest wreq;
    wreq.set_path("/dir/a");
    wreq.set_chunk_index(0);
    wreq.set_create_if_missing(true);
    auto l0 = state.PrepareWriteLease(wreq, steady_t0);
    ASSERT_TRUE(l0.has_value());
    handle0 = l0->reply.chunk_handle();

    // Compact into checkpoint.bin, then perform more mutations in new OpLog.
    ASSERT_TRUE(state.CreateCheckpoint().has_value());

    ASSERT_TRUE(state.CreateFile("/dir/b", 1).has_value());
    wreq.set_path("/dir/b");
    auto l1 = state.PrepareWriteLease(wreq, steady_t0);
    ASSERT_TRUE(l1.has_value());
    handle1 = l1->reply.chunk_handle();

    ASSERT_TRUE(state.Snapshot("/dir/a", "/dir/a_snap").has_value());
    ASSERT_TRUE(state.DeleteFile("/dir/a", sys_t0).has_value());
  }

  // Simulate Master reboot.
  MasterState recovered(test_dir_);
  ASSERT_TRUE(recovered.Recover().has_value());

  // Re-register s1 reporting its chunks so GetFileChunks sees live endpoints.
  gfs_master::HeartbeatRequest hb;
  hb.set_server_id("s1");
  hb.set_endpoint("ep1");
  hb.set_rack_id("rack-1");
  hb.set_disk_free_bytes(1000);
  hb.set_is_full_report(true);
  auto *c0 = hb.add_chunks();
  c0->set_chunk_handle(handle0);
  c0->set_chunk_version(1);
  auto *c1 = hb.add_chunks();
  c1->set_chunk_handle(handle1);
  c1->set_chunk_version(1);
  auto hb_reply = recovered.ProcessHeartbeat(hb, steady_t0);
  EXPECT_EQ(hb_reply.delete_chunk_handles_size(), 0);

  // /dir/a was soft-deleted, /dir/a_snap and /dir/b survived.
  gfs_master::GetFileChunksRequest greq;
  greq.set_start_chunk_index(0);
  greq.set_count(5);

  greq.set_path("/dir/a");
  EXPECT_EQ(recovered.GetFileChunks(greq).status(), gfs_master::MASTER_NOT_FOUND);

  greq.set_path("/dir/a_snap");
  auto snap_reply = recovered.GetFileChunks(greq);
  EXPECT_EQ(snap_reply.status(), gfs_master::MASTER_OK);
  ASSERT_EQ(snap_reply.chunks_size(), 1);
  EXPECT_EQ(snap_reply.chunks(0).chunk_handle(), handle0);
  EXPECT_EQ(snap_reply.chunks(0).chunk_version(), 1U);

  greq.set_path("/dir/b");
  auto b_reply = recovered.GetFileChunks(greq);
  EXPECT_EQ(b_reply.status(), gfs_master::MASTER_OK);
  ASSERT_EQ(b_reply.chunks_size(), 1);
  EXPECT_EQ(b_reply.chunks(0).chunk_handle(), handle1);

  // Next chunk allocation after recovery uses a fresh handle > handle1.
  gfs_master::GetWriteLeaseRequest next_req;
  next_req.set_path("/dir/b");
  next_req.set_chunk_index(1);
  next_req.set_create_if_missing(true);
  auto next_lease = recovered.PrepareWriteLease(next_req, steady_t0);
  ASSERT_TRUE(next_lease.has_value());
  EXPECT_GT(next_lease->reply.chunk_handle(), handle1);
}

} // namespace
} // namespace gfs
