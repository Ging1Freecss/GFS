#include "common/gfs_config.hpp"
#include "storage/chunk_store.hpp"
#include "storage/error.hpp"
#include "storage/mutation_data_cache.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <unistd.h>

namespace {

class ChunkStoreTest : public ::testing::Test {
protected:
  std::filesystem::path test_dir_;

  void SetUp() override {
    const auto *info = ::testing::UnitTest::GetInstance()->current_test_info();
    test_dir_ = std::filesystem::temp_directory_path() /
                ("gfs_chunk_store_test_" + std::to_string(::getpid()) + "_" +
                 info->name());
    std::filesystem::remove_all(test_dir_);
    std::filesystem::create_directories(test_dir_);
  }

  void TearDown() override {
    std::error_code ec;
    std::filesystem::remove_all(test_dir_, ec);
  }

  static void FlipBitInFile(const std::filesystem::path &path,
                            std::uint64_t offset) {
    std::fstream f{path, std::ios::in | std::ios::out | std::ios::binary};
    ASSERT_TRUE(f.is_open());
    f.seekg(static_cast<std::streamoff>(offset));
    char b = 0;
    f.read(&b, 1);
    ASSERT_EQ(f.gcount(), 1);
    b ^= 0x01;
    f.seekp(static_cast<std::streamoff>(offset));
    f.write(&b, 1);
    f.flush();
    ASSERT_TRUE(f.good());
  }
};

TEST_F(ChunkStoreTest, LazyFileGrowthDoesNotPreallocateFullChunk) {
  gfs::GfsConfig config; // 64 MB chunk size
  gfs::ChunkStore store{"cs-1", test_dir_, config};

  ASSERT_TRUE(store.update_version(1, 1, /*create_if_missing=*/true).has_value());

  const std::string payload(1 * gfs::mb_1, 'A');
  auto append_res = store.append(1, 1, payload);
  ASSERT_TRUE(append_res.has_value());
  EXPECT_EQ(*append_res, 0u);

  const auto data_path = store.get_data_file_path(1);
  ASSERT_TRUE(std::filesystem::exists(data_path));
  EXPECT_EQ(std::filesystem::file_size(data_path), 1 * gfs::mb_1);
}

TEST_F(ChunkStoreTest, PadToMaxExtendsWithZerosAndValidChecksums) {
  gfs::GfsConfig config{/*chunk_size_bytes=*/256 * gfs::kb_1,
                        /*checksum_block_size_bytes=*/64 * gfs::kb_1};
  gfs::ChunkStore store{"cs-1", test_dir_, config};

  ASSERT_TRUE(store.update_version(1, 1, true).has_value());
  ASSERT_TRUE(store.append(1, 1, std::string(10 * gfs::kb_1, 'Z')).has_value());

  ASSERT_TRUE(store.pad_to_max(1, 1).has_value());
  EXPECT_EQ(std::filesystem::file_size(store.get_data_file_path(1)),
            256 * gfs::kb_1);

  auto tail = store.read_at(1, 1, 10 * gfs::kb_1, 246 * gfs::kb_1);
  ASSERT_TRUE(tail.has_value());
  EXPECT_EQ(*tail, std::string(246 * gfs::kb_1, '\0'));
}

TEST_F(ChunkStoreTest, BitrotDetectionOnRead) {
  gfs::GfsConfig config{/*chunk_size_bytes=*/256 * gfs::kb_1,
                        /*checksum_block_size_bytes=*/64 * gfs::kb_1};
  gfs::ChunkStore store{"cs-1", test_dir_, config};

  ASSERT_TRUE(store.update_version(1, 1, true).has_value());
  ASSERT_TRUE(store.append(1, 1, std::string(200 * gfs::kb_1, 'B')).has_value());

  // Corrupt 1 bit inside block 1 (64 KB .. 128 KB)
  FlipBitInFile(store.get_data_file_path(1), 70000);

  // Uncorrupted block 0 still reads cleanly before block 1 marks chunk corrupted
  auto good_read = store.read_at(1, 1, 0, 1024);
  ASSERT_TRUE(good_read.has_value());
  EXPECT_EQ(*good_read, std::string(1024, 'B'));

  auto bad_read = store.read_at(1, 1, 70000, 16);
  ASSERT_FALSE(bad_read.has_value());
  EXPECT_EQ(bad_read.error(), gfs::StorageError::ChecksumMismatch);
}

TEST_F(ChunkStoreTest, OverwriteBoundaryCatchesPreExistingCorruption) {
  gfs::GfsConfig config{/*chunk_size_bytes=*/256 * gfs::kb_1,
                        /*checksum_block_size_bytes=*/64 * gfs::kb_1};
  gfs::ChunkStore store{"cs-1", test_dir_, config};

  ASSERT_TRUE(store.update_version(1, 1, true).has_value());
  ASSERT_TRUE(store.append(1, 1, std::string(128 * gfs::kb_1, 'C')).has_value());

  // Corrupt byte 100 in the first half of block 0
  FlipBitInFile(store.get_data_file_path(1), 100);

  // Overwrite only the second half of block 0 (leaving byte 100 untouched)
  auto overwrite_res =
      store.write_at(1, 1, 40 * gfs::kb_1, std::string(8 * gfs::kb_1, 'D'));
  ASSERT_FALSE(overwrite_res.has_value());
  EXPECT_EQ(overwrite_res.error(), gfs::StorageError::ChecksumMismatch);
}

TEST_F(ChunkStoreTest, MultiBlockOverwriteAndReopenPersistence) {
  gfs::GfsConfig config{/*chunk_size_bytes=*/256 * gfs::kb_1,
                        /*checksum_block_size_bytes=*/64 * gfs::kb_1};

  std::string expected(160 * gfs::kb_1, 'E');
  {
    gfs::ChunkStore store{"cs-1", test_dir_, config};
    ASSERT_TRUE(store.update_version(7, 3, true).has_value());
    ASSERT_TRUE(store.append(7, 3, expected).has_value());

    // Overwrite spanning block 0 (partial), block 1 (full), and block 2 (partial)
    const std::string patch(90 * gfs::kb_1, 'X');
    const std::uint64_t patch_offset = 40 * gfs::kb_1;
    ASSERT_TRUE(store.write_at(7, 3, patch_offset, patch).has_value());
    expected.replace(patch_offset, patch.size(), patch);
  }

  // Reopen from disk and verify metadata + full read
  gfs::ChunkStore reopened{"cs-1", test_dir_, config};
  auto chunks = reopened.list_chunks();
  ASSERT_EQ(chunks.size(), 1u);
  EXPECT_EQ(chunks[0].chunk_handle, 7u);
  EXPECT_EQ(chunks[0].chunk_version, 3u);
  EXPECT_EQ(chunks[0].chunk_size, expected.size());
  EXPECT_FALSE(chunks[0].is_corrupted);

  auto read_back = reopened.read_at(7, 3, 0, expected.size());
  ASSERT_TRUE(read_back.has_value());
  EXPECT_EQ(*read_back, expected);

  // Stale version rejected
  auto stale = reopened.read_at(7, 2, 0, 16);
  ASSERT_FALSE(stale.has_value());
  EXPECT_EQ(stale.error(), gfs::StorageError::StaleVersion);
}

TEST(MutationDataCacheTest, LruEvictionRespectsRecentAccess) {
  gfs::GfsConfig config;
  config.mutation_cache_max_bytes_ = 100;
  config.mutation_cache_ttl_ = std::chrono::seconds(60);

  auto cache = gfs::MutationDataCache::create(config);

  ASSERT_TRUE(cache->put("d1", std::string(40, '1')).has_value());
  ASSERT_TRUE(cache->put("d2", std::string(40, '2')).has_value());
  EXPECT_EQ(cache->used_bytes(), 80u);
  EXPECT_EQ(cache->size(), 2u);

  // Touch d1 so d2 becomes the LRU victim
  auto hit_d1 = cache->get("d1");
  ASSERT_TRUE(hit_d1.has_value());
  EXPECT_EQ((*hit_d1)->data_, std::string(40, '1'));

  // Insert d3 (80 + 40 = 120 > 100) -> evicts d2
  ASSERT_TRUE(cache->put("d3", std::string(40, '3')).has_value());
  EXPECT_EQ(cache->used_bytes(), 80u);
  EXPECT_EQ(cache->size(), 2u);

  auto miss_d2 = cache->get("d2");
  ASSERT_FALSE(miss_d2.has_value());
  EXPECT_EQ(miss_d2.error(), gfs::StorageError::BufferExpired);

  EXPECT_TRUE(cache->get("d1").has_value());
  EXPECT_TRUE(cache->get("d3").has_value());
}

TEST(MutationDataCacheTest, TtlExpirationEvictsStaleEntries) {
  gfs::GfsConfig config;
  config.mutation_cache_max_bytes_ = 1024;
  config.mutation_cache_ttl_ = std::chrono::milliseconds(30);

  auto cache = gfs::MutationDataCache::create(config);
  ASSERT_TRUE(cache->put("d1", std::string(25, 'T')).has_value());
  EXPECT_EQ(cache->used_bytes(), 25u);

  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  auto res = cache->get("d1");
  ASSERT_FALSE(res.has_value());
  EXPECT_EQ(res.error(), gfs::StorageError::BufferExpired);
  EXPECT_EQ(cache->size(), 0u);
  EXPECT_EQ(cache->used_bytes(), 0u);
}

TEST(MutationDataCacheTest, InFlightSharedPtrSurvivesEvictionAndTracksRam) {
  gfs::GfsConfig config;
  config.mutation_cache_max_bytes_ = 100;
  config.mutation_cache_ttl_ = std::chrono::seconds(60);

  auto cache = gfs::MutationDataCache::create(config);
  ASSERT_TRUE(cache->put("d1", std::string(50, 'A')).has_value());

  // Caller grabs shared_ptr before d2 pushes d1 to the back of lru_list_
  auto held_res = cache->get("d1");
  ASSERT_TRUE(held_res.has_value());
  auto held = std::move(*held_res);

  ASSERT_TRUE(cache->put("d2", std::string(40, 'B')).has_value());

  // Put d3 (40B): evicts d1 (50B) and d2 (40B) from lru_list_, leaving
  // physical d1 (50B) + d3 (40B) = 90B <= 100B
  ASSERT_TRUE(cache->put("d3", std::string(40, 'C')).has_value());
  EXPECT_EQ(cache->size(), 1u);
  EXPECT_EQ(cache->used_bytes(), 90u);

  // d1 is gone from cache index, but held buffer is still valid!
  EXPECT_FALSE(cache->get("d1").has_value());
  EXPECT_EQ(held->data_, std::string(50, 'A'));

  // Once worker finishes and drops held, custom deleter frees the 50B
  held.reset();
  EXPECT_EQ(cache->used_bytes(), 40u);
}

TEST(MutationDataCacheTest, BackpressureWhenAllRamPinnedAndInputValidation) {
  gfs::GfsConfig config;
  config.mutation_cache_max_bytes_ = 100;
  config.mutation_cache_ttl_ = std::chrono::seconds(60);

  auto cache = gfs::MutationDataCache::create(config);

  auto empty_id = cache->put("", "abc");
  ASSERT_FALSE(empty_id.has_value());
  EXPECT_EQ(empty_id.error(), gfs::StorageError::InvalidArgument);

  auto empty_payload = cache->put("k", "");
  ASSERT_FALSE(empty_payload.has_value());
  EXPECT_EQ(empty_payload.error(), gfs::StorageError::InvalidArgument);

  auto too_large = cache->put("k", std::string(101, 'X'));
  ASSERT_FALSE(too_large.has_value());
  EXPECT_EQ(too_large.error(), gfs::StorageError::PayloadTooLarge);

  // Pin 60B in-flight; pushing 60B must fail with CacheBusy until released
  ASSERT_TRUE(cache->put("d1", std::string(60, 'P')).has_value());
  auto pinned = *cache->get("d1");

  auto busy = cache->put("d2", std::string(60, 'Q'));
  ASSERT_FALSE(busy.has_value());
  EXPECT_EQ(busy.error(), gfs::StorageError::CacheBusy);

  pinned.reset();
  EXPECT_TRUE(cache->put("d2", std::string(60, 'Q')).has_value());
}

} // namespace
