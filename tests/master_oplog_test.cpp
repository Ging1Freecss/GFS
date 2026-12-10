#include "storage/master_oplog.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <string>
#include <vector>

namespace gfs {
namespace {

class MasterOpLogTest : public ::testing::Test {
protected:
  std::filesystem::path test_dir_;

  void SetUp() override {
    const auto *info = ::testing::UnitTest::GetInstance()->current_test_info();
    const auto unique_suffix =
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    test_dir_ = std::filesystem::temp_directory_path() /
                (std::string("gfs_master_oplog_test_") + info->name() + "_" +
                 unique_suffix);
    std::filesystem::create_directories(test_dir_);
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(test_dir_, ec);
  }
};

TEST_F(MasterOpLogTest, AllSevenOpLogEntryTypesRoundTrip) {
  {
    MasterOpLog oplog(test_dir_);

    gfs_master::OpLogEntry e1;
    e1.mutable_mkdir()->set_path("/data/logs");
    ASSERT_TRUE(oplog.Append(e1).has_value());

    gfs_master::OpLogEntry e2;
    e2.mutable_create_file()->set_path("/data/logs/app.log");
    e2.mutable_create_file()->set_replication_factor(3);
    ASSERT_TRUE(oplog.Append(e2).has_value());

    gfs_master::OpLogEntry e3;
    e3.mutable_delete_file()->set_path("/data/logs/old.log");
    e3.mutable_delete_file()->set_hidden_name("old_1700000000");
    e3.mutable_delete_file()->set_deleted_at_epoch_ms(1700000000123);
    ASSERT_TRUE(oplog.Append(e3).has_value());

    gfs_master::OpLogEntry e4;
    e4.mutable_erase_hidden()->set_hidden_name("old_1700000000");
    ASSERT_TRUE(oplog.Append(e4).has_value());

    gfs_master::OpLogEntry e5;
    e5.mutable_snapshot()->set_src_path("/data/logs");
    e5.mutable_snapshot()->set_dst_path("/data/logs_snap");
    ASSERT_TRUE(oplog.Append(e5).has_value());

    gfs_master::OpLogEntry e6;
    e6.mutable_allocate_chunk()->set_file_path("/data/logs/app.log");
    e6.mutable_allocate_chunk()->set_chunk_index(0);
    e6.mutable_allocate_chunk()->set_chunk_handle(101);
    e6.mutable_allocate_chunk()->set_next_chunk_handle(102);
    ASSERT_TRUE(oplog.Append(e6).has_value());

    gfs_master::OpLogEntry e7;
    e7.mutable_set_chunk_version()->set_chunk_handle(101);
    e7.mutable_set_chunk_version()->set_new_version(2);
    ASSERT_TRUE(oplog.Append(e7).has_value());
  }

  MasterOpLog reader(test_dir_);
  std::vector<gfs_master::OpLogEntry> replayed;
  auto res = reader.ReplaySegment(
      1, [&](const gfs_master::OpLogEntry &entry)
             -> std::expected<void, StorageError> {
        replayed.push_back(entry);
        return {};
      });
  ASSERT_TRUE(res.has_value());
  ASSERT_EQ(replayed.size(), 7U);

  EXPECT_EQ(replayed[0].op_case(), gfs_master::OpLogEntry::kMkdir);
  EXPECT_EQ(replayed[0].mkdir().path(), "/data/logs");

  EXPECT_EQ(replayed[1].op_case(), gfs_master::OpLogEntry::kCreateFile);
  EXPECT_EQ(replayed[1].create_file().path(), "/data/logs/app.log");
  EXPECT_EQ(replayed[1].create_file().replication_factor(), 3U);

  EXPECT_EQ(replayed[2].op_case(), gfs_master::OpLogEntry::kDeleteFile);
  EXPECT_EQ(replayed[2].delete_file().path(), "/data/logs/old.log");
  EXPECT_EQ(replayed[2].delete_file().hidden_name(), "old_1700000000");
  EXPECT_EQ(replayed[2].delete_file().deleted_at_epoch_ms(), 1700000000123);

  EXPECT_EQ(replayed[3].op_case(), gfs_master::OpLogEntry::kEraseHidden);
  EXPECT_EQ(replayed[3].erase_hidden().hidden_name(), "old_1700000000");

  EXPECT_EQ(replayed[4].op_case(), gfs_master::OpLogEntry::kSnapshot);
  EXPECT_EQ(replayed[4].snapshot().src_path(), "/data/logs");
  EXPECT_EQ(replayed[4].snapshot().dst_path(), "/data/logs_snap");

  EXPECT_EQ(replayed[5].op_case(), gfs_master::OpLogEntry::kAllocateChunk);
  EXPECT_EQ(replayed[5].allocate_chunk().file_path(), "/data/logs/app.log");
  EXPECT_EQ(replayed[5].allocate_chunk().chunk_index(), 0U);
  EXPECT_EQ(replayed[5].allocate_chunk().chunk_handle(), 101U);
  EXPECT_EQ(replayed[5].allocate_chunk().next_chunk_handle(), 102U);

  EXPECT_EQ(replayed[6].op_case(), gfs_master::OpLogEntry::kSetChunkVersion);
  EXPECT_EQ(replayed[6].set_chunk_version().chunk_handle(), 101U);
  EXPECT_EQ(replayed[6].set_chunk_version().new_version(), 2U);
}

TEST_F(MasterOpLogTest, TornTailRecoveryTruncatesAndAllowsSubsequentAppend) {
  {
    MasterOpLog oplog(test_dir_);
    for (int i = 1; i <= 3; ++i) {
      gfs_master::OpLogEntry entry;
      entry.mutable_mkdir()->set_path("/dir_" + std::to_string(i));
      ASSERT_TRUE(oplog.Append(entry).has_value());
    }
  }

  // Simulate crash mid-write by appending 5 garbage bytes to oplog_1.bin.
  const auto seg_path = test_dir_ / "oplog_1.bin";
  const auto valid_size = std::filesystem::file_size(seg_path);
  {
    std::ofstream raw(seg_path, std::ios::binary | std::ios::app);
    ASSERT_TRUE(raw.is_open());
    const char torn_bytes[5] = {'\x10', '\x00', '\x00', '\x00', '\xFF'};
    raw.write(torn_bytes, sizeof(torn_bytes));
  }
  ASSERT_EQ(std::filesystem::file_size(seg_path), valid_size + 5);

  MasterOpLog recovered(test_dir_);
  std::vector<gfs_master::OpLogEntry> replayed;
  auto replay_res = recovered.ReplaySegment(
      1, [&](const gfs_master::OpLogEntry &entry)
             -> std::expected<void, StorageError> {
        replayed.push_back(entry);
        return {};
      });
  ASSERT_TRUE(replay_res.has_value());
  ASSERT_EQ(replayed.size(), 3U);
  EXPECT_EQ(std::filesystem::file_size(seg_path), valid_size);

  // Append a 4th record after truncation and verify all 4 replay cleanly.
  recovered.SetCurrentSeq(1);
  gfs_master::OpLogEntry e4;
  e4.mutable_mkdir()->set_path("/dir_4");
  ASSERT_TRUE(recovered.Append(e4).has_value());

  std::vector<gfs_master::OpLogEntry> replayed_after;
  ASSERT_TRUE(recovered
                  .ReplaySegment(
                      1, [&](const gfs_master::OpLogEntry &entry)
                             -> std::expected<void, StorageError> {
                        replayed_after.push_back(entry);
                        return {};
                      })
                  .has_value());
  ASSERT_EQ(replayed_after.size(), 4U);
  EXPECT_EQ(replayed_after[3].mkdir().path(), "/dir_4");
}

TEST_F(MasterOpLogTest, NumericOrderingAndCheckpointPruning) {
  MasterOpLog oplog(test_dir_);

  // Create oplog_1 .. oplog_10.
  for (int seq = 1; seq <= 10; ++seq) {
    gfs_master::OpLogEntry entry;
    entry.mutable_mkdir()->set_path("/seg_" + std::to_string(seq));
    ASSERT_TRUE(oplog.Append(entry).has_value());
    if (seq < 10) {
      auto rot = oplog.RotateToNextSeq();
      ASSERT_TRUE(rot.has_value());
      EXPECT_EQ(*rot, static_cast<std::uint64_t>(seq));
    }
  }

  auto seqs_res = oplog.ListLogSequences();
  ASSERT_TRUE(seqs_res.has_value());
  ASSERT_EQ(seqs_res->size(), 10U);
  for (std::uint64_t i = 0; i < 10; ++i) {
    EXPECT_EQ((*seqs_res)[i], i + 1);
  }

  // Save checkpoint covering up to seq 9 and prune oplog_1..9.
  gfs_master::MasterCheckpoint ckpt;
  ckpt.set_checkpoint_oplog_seq(9);
  ckpt.set_next_chunk_handle(42);
  auto *chunk = ckpt.add_chunks();
  chunk->set_chunk_handle(41);
  chunk->set_chunk_version(3);
  chunk->set_ref_count(2);
  auto *node = ckpt.add_nodes();
  node->set_segment("/");
  node->set_is_directory(true);
  node->set_child_count(1);

  ASSERT_TRUE(oplog.SaveCheckpoint(ckpt).has_value());
  ASSERT_TRUE(oplog.DeleteSegmentsUpTo(9).has_value());

  auto remaining_res = oplog.ListLogSequences();
  ASSERT_TRUE(remaining_res.has_value());
  ASSERT_EQ(remaining_res->size(), 1U);
  EXPECT_EQ((*remaining_res)[0], 10U);

  // Append an extra entry to oplog_10 and verify recovery from checkpoint + 10.
  gfs_master::OpLogEntry extra;
  extra.mutable_create_file()->set_path("/seg_10/file");
  extra.mutable_create_file()->set_replication_factor(2);
  ASSERT_TRUE(oplog.Append(extra).has_value());

  MasterOpLog reader(test_dir_);
  auto loaded = reader.LoadCheckpoint();
  ASSERT_TRUE(loaded.has_value());
  ASSERT_TRUE(loaded->has_value());
  EXPECT_EQ((*loaded)->checkpoint_oplog_seq(), 9U);
  EXPECT_EQ((*loaded)->next_chunk_handle(), 42U);
  ASSERT_EQ((*loaded)->chunks_size(), 1);
  EXPECT_EQ((*loaded)->chunks(0).chunk_handle(), 41U);
  EXPECT_EQ((*loaded)->chunks(0).chunk_version(), 3U);
  EXPECT_EQ((*loaded)->chunks(0).ref_count(), 2U);

  std::vector<gfs_master::OpLogEntry> replayed;
  ASSERT_TRUE(reader
                  .ReplaySegment(
                      10, [&](const gfs_master::OpLogEntry &entry)
                              -> std::expected<void, StorageError> {
                        replayed.push_back(entry);
                        return {};
                      })
                  .has_value());
  ASSERT_EQ(replayed.size(), 2U);
  EXPECT_EQ(replayed[0].mkdir().path(), "/seg_10");
  EXPECT_EQ(replayed[1].create_file().path(), "/seg_10/file");
}

TEST_F(MasterOpLogTest, InterruptedCheckpointCleanupAndCorruptionDetection) {
  const auto tmp_stage = test_dir_ / ".tmp_stage_999_0_checkpoint.bin";
  {
    std::ofstream tmp(tmp_stage, std::ios::binary);
    tmp << "partial";
  }
  ASSERT_TRUE(std::filesystem::exists(tmp_stage));

  MasterOpLog oplog(test_dir_);

  // No checkpoint.bin yet: cleans up .tmp_stage_* and returns std::nullopt.
  auto empty_ckpt = oplog.LoadCheckpoint();
  ASSERT_TRUE(empty_ckpt.has_value());
  EXPECT_FALSE(empty_ckpt->has_value());
  EXPECT_FALSE(std::filesystem::exists(tmp_stage));

  // Save valid checkpoint + leave another .tmp_stage_* file.
  gfs_master::MasterCheckpoint ckpt;
  ckpt.set_checkpoint_oplog_seq(1);
  ckpt.set_next_chunk_handle(7);
  ASSERT_TRUE(oplog.SaveCheckpoint(ckpt).has_value());

  {
    std::ofstream tmp(tmp_stage, std::ios::binary);
    tmp << "leftover";
  }

  auto loaded = oplog.LoadCheckpoint();
  ASSERT_TRUE(loaded.has_value());
  ASSERT_TRUE(loaded->has_value());
  EXPECT_EQ((*loaded)->checkpoint_oplog_seq(), 1U);
  EXPECT_EQ((*loaded)->next_chunk_handle(), 7U);
  EXPECT_FALSE(std::filesystem::exists(tmp_stage));

  // Flip last byte of checkpoint.bin -> CRC mismatch -> MetaCorrupted.
  const auto ckpt_path = test_dir_ / "checkpoint.bin";
  std::fstream corrupt(ckpt_path,
                       std::ios::binary | std::ios::in | std::ios::out);
  ASSERT_TRUE(corrupt.is_open());
  corrupt.seekg(-1, std::ios::end);
  char byte = 0;
  corrupt.get(byte);
  byte ^= static_cast<char>(0xFF);
  corrupt.seekp(-1, std::ios::end);
  corrupt.put(byte);
  corrupt.close();

  auto bad_ckpt = oplog.LoadCheckpoint();
  ASSERT_FALSE(bad_ckpt.has_value());
  EXPECT_EQ(bad_ckpt.error(), StorageError::MetaCorrupted);
}

} // namespace
} // namespace gfs
