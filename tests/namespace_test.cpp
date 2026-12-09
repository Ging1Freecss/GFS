#include "paths/path_locks.hpp"
#include "storage/error.hpp"
#include "storage/namespace_trie.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

using namespace std::chrono_literals;

auto MakeFileNode(std::string segment, std::uint64_t repl = 3,
                  std::vector<std::uint64_t> chunks = {})
    -> std::unique_ptr<gfs::TrieNode> {
  auto node = std::make_unique<gfs::TrieNode>();
  node->segment_ = std::move(segment);
  node->is_directory_ = false;
  node->file_meta_ = gfs::FileMetadata{
      .replication_factor_ = repl,
      .chunk_handles_ = std::move(chunks),
  };
  return node;
}

TEST(ParsePathTest, ValidAndInvalidPaths) {
  // Root path
  auto root_prefixes = gfs::ParsePath("/", false);
  ASSERT_TRUE(root_prefixes.has_value());
  ASSERT_EQ(root_prefixes->size(), 1u);
  EXPECT_EQ((*root_prefixes)[0], (std::pair<std::string, std::uint64_t>{"/", 0}));

  auto root_segs = gfs::ParsePathToSegment("/", false);
  ASSERT_TRUE(root_segs.has_value());
  EXPECT_TRUE(root_segs->empty());

  // Multi-segment path
  auto prefixes = gfs::ParsePath("/a/b/c", false);
  ASSERT_TRUE(prefixes.has_value());
  ASSERT_EQ(prefixes->size(), 4u);
  EXPECT_EQ((*prefixes)[0], (std::pair<std::string, std::uint64_t>{"/", 0}));
  EXPECT_EQ((*prefixes)[1], (std::pair<std::string, std::uint64_t>{"/a", 1}));
  EXPECT_EQ((*prefixes)[2], (std::pair<std::string, std::uint64_t>{"/a/b", 2}));
  EXPECT_EQ((*prefixes)[3], (std::pair<std::string, std::uint64_t>{"/a/b/c", 3}));

  auto segs = gfs::ParsePathToSegment("/a/b/c", false);
  ASSERT_TRUE(segs.has_value());
  EXPECT_EQ(*segs, (std::vector<std::string>{"a", "b", "c"}));

  // Invalid formats
  EXPECT_FALSE(gfs::ParsePath("", false).has_value());
  EXPECT_FALSE(gfs::ParsePath("a/b", false).has_value());
  EXPECT_FALSE(gfs::ParsePath("/a/b/", false).has_value());
  EXPECT_FALSE(gfs::ParsePath("/a//b", false).has_value());
  EXPECT_FALSE(gfs::ParsePath("//a", false).has_value());
  EXPECT_FALSE(gfs::ParsePath("/a/.", false).has_value());
  EXPECT_FALSE(gfs::ParsePath("/a/..", false).has_value());
  EXPECT_FALSE(gfs::ParsePath(std::string_view{"/a/b\0c", 6}, false).has_value());

  EXPECT_FALSE(gfs::ParsePathToSegment("", false).has_value());
  EXPECT_FALSE(gfs::ParsePathToSegment("/a//b", false).has_value());
  EXPECT_FALSE(gfs::ParsePathToSegment("/a/../b", false).has_value());
  EXPECT_FALSE(
      gfs::ParsePathToSegment(std::string_view{"/a\0b", 4}, false).has_value());

  // Internal /.hidden handling
  EXPECT_FALSE(gfs::ParsePath("/.hidden", false).has_value());
  EXPECT_FALSE(gfs::ParsePath("/.hidden/old_1", false).has_value());
  EXPECT_TRUE(gfs::ParsePath("/.hidden/old_1", true).has_value());
  EXPECT_TRUE(gfs::ParsePathToSegment("/.hidden/old_1", true).has_value());
  EXPECT_TRUE(gfs::ParsePath("/home/user/.hidden", false).has_value());
}

TEST(PathLockManagerTest, CleanupAndMoveAssignmentReleaseOldLocks) {
  auto mgr = gfs::PathLockManager::create();
  EXPECT_EQ(mgr->TrackedLockCount(), 0u);

  {
    auto g1 = mgr->AcquireLock("/a/b/c", false, gfs::write_lock);
    ASSERT_TRUE(g1.has_value());
    EXPECT_EQ(mgr->TrackedLockCount(), 4u); // "/", "/a", "/a/b", "/a/b/c"

    // Move-assign onto active guard should release & prune old paths ("/a/b/c")
    auto g2 = mgr->AcquireLock("/x/y", false, gfs::read_lock);
    ASSERT_TRUE(g2.has_value());
    *g1 = std::move(*g2);

    // "/", "/a", "/a/b", "/a/b/c" pruned; "/", "/x", "/x/y" remain
    EXPECT_EQ(mgr->TrackedLockCount(), 3u);
  }

  EXPECT_EQ(mgr->TrackedLockCount(), 0u);
}

TEST(PathLockManagerTest, SnapshotValidationAndSiblingSupport) {
  auto mgr = gfs::PathLockManager::create();

  // Invalid self-nesting / root cases
  EXPECT_FALSE(mgr->AcquireLock("/a/b", "/a/b", false, gfs::snapshot_lock).has_value());
  EXPECT_FALSE(mgr->AcquireLock("/", "/backup", false, gfs::snapshot_lock).has_value());
  EXPECT_FALSE(mgr->AcquireLock("/a/b", "/", false, gfs::snapshot_lock).has_value());
  EXPECT_FALSE(
      mgr->AcquireLock("/a/b", "/a/b/copy", false, gfs::snapshot_lock).has_value());

  // Sibling with shared prefix MUST succeed
  {
    auto sib = mgr->AcquireLock("/a/b", "/a/b_backup", false, gfs::snapshot_lock);
    ASSERT_TRUE(sib.has_value());
  }
  EXPECT_EQ(mgr->TrackedLockCount(), 0u);
}

TEST(PathLockManagerTest, SnapshotSerializesChildWritesAndReverseSnapshotsNeverDeadlock) {
  auto mgr = gfs::PathLockManager::create();

  // Verify Snapshot("/a/b", "/save/b") blocks Write("/a/b/c") until released
  auto snap_guard =
      mgr->AcquireLock("/a/b", "/save/b", false, gfs::snapshot_lock);
  ASSERT_TRUE(snap_guard.has_value());

  std::atomic<bool> child_acquired{false};
  std::jthread writer([&]() {
    auto g = mgr->AcquireLock("/a/b/c", false, gfs::write_lock);
    EXPECT_TRUE(g.has_value());
    child_acquired.store(true);
  });

  std::this_thread::sleep_for(30ms);
  EXPECT_FALSE(child_acquired.load());

  // Release snapshot guard -> child writer should proceed immediately
  {
    auto drop = std::move(*snap_guard);
  }
  writer.join();
  EXPECT_TRUE(child_acquired.load());

  // 8-thread stress test with reverse snapshots & concurrent reads/writes
  std::atomic<int> failures{0};
  std::vector<std::jthread> threads;
  for (int t = 0; t < 8; ++t) {
    threads.emplace_back([&, t]() {
      for (int iter = 0; iter < 50; ++iter) {
        if (t % 4 == 0) {
          auto g = mgr->AcquireLock("/a/b", "/save/b", false, gfs::snapshot_lock);
          if (!g) failures.fetch_add(1);
        } else if (t % 4 == 1) {
          auto g = mgr->AcquireLock("/save/b", "/a/b", false, gfs::snapshot_lock);
          if (!g) failures.fetch_add(1);
        } else if (t % 4 == 2) {
          std::string p = "/a/b/file_" + std::to_string(t);
          auto g = mgr->AcquireLock(p, false, gfs::write_lock);
          if (!g) failures.fetch_add(1);
        } else {
          auto g = mgr->AcquireLock("/a/b/file_0", false, gfs::read_lock);
          if (!g) failures.fetch_add(1);
        }
      }
    });
  }
  threads.clear();

  EXPECT_EQ(failures.load(), 0);
  EXPECT_EQ(mgr->TrackedLockCount(), 0u);
}

TEST(NamespaceTrieTest, CreateDirectoriesInsertValidateAndErrors) {
  gfs::NamespaceTrie trie;

  // Create nested directory chain /a/b/c/d
  ASSERT_TRUE(trie.CreateDirectories({"a", "b", "c", "d"}).has_value());
  // Idempotent on existing dirs
  ASSERT_TRUE(trie.CreateDirectories({"a", "b"}).has_value());

  // ValidateCreateTarget for /a/b/c/d/e succeeds before insertion
  ASSERT_TRUE(trie.ValidateCreateTarget({"a", "b", "c", "d", "e"}).has_value());

  // Insert file "e"
  ASSERT_TRUE(
      trie.InsertNode({"a", "b", "c", "d"}, MakeFileNode("e", 3, {101, 102}))
          .has_value());

  // Duplicate target fails ValidateCreateTarget & InsertNode
  auto dup_val = trie.ValidateCreateTarget({"a", "b", "c", "d", "e"});
  ASSERT_FALSE(dup_val.has_value());
  EXPECT_EQ(dup_val.error(), gfs_master::MasterStatus::MASTER_ALREADY_EXISTS);

  auto dup_ins =
      trie.InsertNode({"a", "b", "c", "d"}, MakeFileNode("e", 3, {}));
  ASSERT_FALSE(dup_ins.has_value());
  EXPECT_EQ(dup_ins.error(), gfs_master::MasterStatus::MASTER_ALREADY_EXISTS);

  // Trying to create dirs or insert under file "e" must fail with MASTER_INVALID_PATH
  auto bad_dirs = trie.CreateDirectories({"a", "b", "c", "d", "e", "sub", "x"});
  ASSERT_FALSE(bad_dirs.has_value());
  EXPECT_EQ(bad_dirs.error(), gfs_master::MasterStatus::MASTER_INVALID_PATH);

  auto bad_ins =
      trie.InsertNode({"a", "b", "c", "d", "e"}, MakeFileNode("child"));
  ASSERT_FALSE(bad_ins.has_value());
  EXPECT_EQ(bad_ins.error(), gfs_master::MasterStatus::MASTER_INVALID_PATH);

  // AppendChunkHandle + GetFileMetaCopy
  ASSERT_TRUE(trie.AppendChunkHandle({"a", "b", "c", "d", "e"}, 103).has_value());
  auto meta = trie.GetFileMetaCopy({"a", "b", "c", "d", "e"});
  ASSERT_TRUE(meta.has_value());
  EXPECT_EQ(meta->chunk_handles_, (std::vector<std::uint64_t>{101, 102, 103}));

  // GetFileMetaCopy on a directory fails cleanly
  auto dir_meta = trie.GetFileMetaCopy({"a", "b"});
  ASSERT_FALSE(dir_meta.has_value());
  EXPECT_EQ(dir_meta.error(), gfs_master::MasterStatus::MASTER_INVALID_PATH);
}

TEST(NamespaceTrieTest, CloneSubtreeSnapshotIsolation) {
  gfs::NamespaceTrie trie;
  ASSERT_TRUE(trie.CreateDirectories({"a", "b", "c", "d"}).has_value());
  ASSERT_TRUE(trie.CreateDirectories({"backup"}).has_value());
  ASSERT_TRUE(
      trie.InsertNode({"a", "b", "c", "d"}, MakeFileNode("e", 3, {10, 20}))
          .has_value());

  // Clone /a/b/c -> /backup/copy
  auto cloned = trie.CloneSubtree({"a", "b", "c"});
  ASSERT_TRUE(cloned.has_value());
  auto &[cloned_root, collected_chunks] = *cloned;

  EXPECT_EQ(collected_chunks, (std::vector<std::uint64_t>{10, 20}));

  cloned_root->segment_ = "copy";
  ASSERT_TRUE(trie.InsertNode({"backup"}, std::move(cloned_root)).has_value());

  // /backup/copy/d/e is readable with [10, 20]
  auto snap_meta = trie.GetFileMetaCopy({"backup", "copy", "d", "e"});
  ASSERT_TRUE(snap_meta.has_value());
  EXPECT_EQ(snap_meta->chunk_handles_, (std::vector<std::uint64_t>{10, 20}));

  // Mutating original does NOT affect snapshot
  ASSERT_TRUE(trie.AppendChunkHandle({"a", "b", "c", "d", "e"}, 30).has_value());
  auto orig_after = trie.GetFileMetaCopy({"a", "b", "c", "d", "e"});
  auto snap_after = trie.GetFileMetaCopy({"backup", "copy", "d", "e"});
  ASSERT_TRUE(orig_after.has_value());
  ASSERT_TRUE(snap_after.has_value());
  EXPECT_EQ(orig_after->chunk_handles_, (std::vector<std::uint64_t>{10, 20, 30}));
  EXPECT_EQ(snap_after->chunk_handles_, (std::vector<std::uint64_t>{10, 20}));
}

TEST(NamespaceTrieTest, SoftDeleteMoveToHiddenAndGarbageCollection) {
  gfs::NamespaceTrie trie;
  ASSERT_TRUE(trie.CreateDirectories({"logs"}).has_value());
  ASSERT_TRUE(
      trie.InsertNode({"logs"}, MakeFileNode("app.log", 3, {55, 56})).has_value());

  const auto t_del = std::chrono::system_clock::time_point{1000s};
  ASSERT_TRUE(trie.MoveTohidden({"logs", "app.log"}, "app.log_1", t_del)
                  .has_value());

  // Original path is gone and can immediately be recreated
  auto old_lookup = trie.GetFileMetaCopy({"logs", "app.log"});
  ASSERT_FALSE(old_lookup.has_value());
  EXPECT_EQ(old_lookup.error(), gfs_master::MasterStatus::MASTER_NOT_FOUND);
  ASSERT_TRUE(
      trie.InsertNode({"logs"}, MakeFileNode("app.log", 3, {99})).has_value());

  // Not expired yet before t_del, expired at t_del
  EXPECT_TRUE(trie.CollectExpiredHidden(t_del - 1s).empty());
  auto expired = trie.CollectExpiredHidden(t_del);
  EXPECT_EQ(expired, (std::vector<std::string>{"app.log_1"}));

  auto freed_chunks = trie.EraseHidden("app.log_1");
  ASSERT_TRUE(freed_chunks.has_value());
  EXPECT_EQ(*freed_chunks, (std::vector<std::uint64_t>{55, 56}));
  EXPECT_TRUE(trie.CollectExpiredHidden(t_del).empty());
}

TEST(NamespaceTrieTest, ExportDfsAndRebuildRoundTrip) {
  gfs::NamespaceTrie src;
  ASSERT_TRUE(src.CreateDirectories({"a", "b"}).has_value());
  ASSERT_TRUE(
      src.InsertNode({"a", "b"}, MakeFileNode("f1", 3, {1, 2})).has_value());
  ASSERT_TRUE(
      src.InsertNode({"a"}, MakeFileNode("f2", 2, {3})).has_value());

  const auto t_del = std::chrono::system_clock::time_point{500s};
  ASSERT_TRUE(src.MoveTohidden({"a", "f2"}, "f2_del", t_del).has_value());

  const auto records = src.ExportDfs();
  ASSERT_FALSE(records.empty());

  gfs::NamespaceTrie restored;
  ASSERT_TRUE(restored.RebuildFromDfs(records).has_value());

  auto f1_meta = restored.GetFileMetaCopy({"a", "b", "f1"});
  ASSERT_TRUE(f1_meta.has_value());
  EXPECT_EQ(f1_meta->chunk_handles_, (std::vector<std::uint64_t>{1, 2}));
  EXPECT_EQ(f1_meta->replication_factor_, 3u);

  // Hidden entry & deletion timestamp also survived rebuild
  auto expired = restored.CollectExpiredHidden(t_del);
  EXPECT_EQ(expired, (std::vector<std::string>{"f2_del"}));

  // Truncated checkpoint records must fail cleanly
  std::vector<gfs::CheckpointTrieNodeRecord> truncated = records;
  truncated.pop_back();
  EXPECT_FALSE(restored.RebuildFromDfs(truncated).has_value());
  EXPECT_FALSE(restored.RebuildFromDfs({}).has_value());
}

} // namespace
