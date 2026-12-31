#include "chunkserver.hpp"
#include "common/endian_helper.hpp"
#include "common/gfs_config.hpp"
#include "gfs_client.hpp"
#include "master_server.hpp"
#include "master_state.hpp"

#include <absl/crc/crc32c.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace gfs {
namespace {

using namespace std::chrono_literals;

constexpr std::uint32_t kRecordMagic = 0x52454331u; // "REC1"
constexpr std::size_t kHeaderSize = 16u;            // magic + writer + seq + len
constexpr std::size_t kFooterSize = 4u;             // crc32c

void AppendU32LE(std::string &out, std::uint32_t val) {
  const std::uint32_t le = to_little_endian_32(val);
  out.append(reinterpret_cast<const char *>(&le), sizeof(le));
}

auto ReadU32LE(const char *ptr) -> std::uint32_t {
  std::uint32_t le = 0;
  std::memcpy(&le, ptr, sizeof(le));
  return from_little_endian_32(le);
}

auto MakePattern(std::size_t size, std::uint8_t seed) -> std::string {
  std::string out(size, '\0');
  for (std::size_t i = 0; i < size; ++i) {
    out[i] = static_cast<char>((i * 31u + seed) & 0xFFu);
  }
  return out;
}

// Self-identifying record layout:
// [magic:u32][writer_id:u32][seq:u32][payload_len:u32][payload][crc32c:u32]
auto EncodeRecord(std::uint32_t writer_id, std::uint32_t seq,
                  std::string_view payload) -> std::string {
  std::string out;
  out.reserve(kHeaderSize + payload.size() + kFooterSize);
  AppendU32LE(out, kRecordMagic);
  AppendU32LE(out, writer_id);
  AppendU32LE(out, seq);
  AppendU32LE(out, static_cast<std::uint32_t>(payload.size()));
  out.append(payload);
  const auto crc = static_cast<std::uint32_t>(absl::ComputeCrc32c(out));
  AppendU32LE(out, crc);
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

// Scans a raw chunk buffer for valid framed records, skipping zero padding and
// any partial/corrupt fragments.
void ScanChunkForRecords(const std::string &buf,
                         std::set<std::pair<std::uint32_t, std::uint32_t>> &seen) {
  std::size_t pos = 0;
  while (pos + kHeaderSize + kFooterSize <= buf.size()) {
    const std::uint32_t magic = ReadU32LE(buf.data() + pos);
    if (magic != kRecordMagic) {
      ++pos;
      continue;
    }

    const std::uint32_t writer_id = ReadU32LE(buf.data() + pos + 4);
    const std::uint32_t seq = ReadU32LE(buf.data() + pos + 8);
    const std::uint32_t payload_len = ReadU32LE(buf.data() + pos + 12);
    const std::size_t total_len = kHeaderSize + payload_len + kFooterSize;
    if (pos + total_len > buf.size()) {
      ++pos;
      continue;
    }

    const auto expected_crc = static_cast<std::uint32_t>(absl::ComputeCrc32c(
        std::string_view{buf.data() + pos, kHeaderSize + payload_len}));
    const std::uint32_t actual_crc =
        ReadU32LE(buf.data() + pos + kHeaderSize + payload_len);
    if (expected_crc != actual_crc) {
      ++pos;
      continue;
    }

    seen.emplace(writer_id, seq);
    pos += total_len;
  }
}

class RecordAppendTest : public ::testing::Test {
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
                ("gfs_record_append_test_" +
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
    ASSERT_TRUE(master_state_->Mkdir("/append").has_value());
  }

  auto DefaultConfig() const -> GfsConfig {
    GfsConfig cfg{256 * kb_1, 64 * kb_1};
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

  auto GetAllChunkLocations(const std::string &path)
      -> std::vector<gfs_master::ChunkLocation> {
    gfs_master::GetFileChunksRequest req;
    req.set_path(path);
    req.set_start_chunk_index(0);
    req.set_count(128);
    auto reply = master_state_->GetFileChunks(req);
    EXPECT_EQ(reply.status(), gfs_master::MasterStatus::MASTER_OK);
    return {reply.chunks().begin(), reply.chunks().end()};
  }

  std::filesystem::path test_dir_;
  std::shared_ptr<MasterState> master_state_;
  std::shared_ptr<MasterServer> master_server_;
  std::jthread master_thread_;
  std::string master_endpoint_;
  std::vector<ChunkNode> nodes_;
};

TEST_F(RecordAppendTest, RejectsEmptyAndOversizedRecords) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient client{master_endpoint_, cfg};
  ASSERT_TRUE(client.create_file("/append/limits", 3).has_value());

  EXPECT_FALSE(client.append("/append/limits", "").has_value());

  const std::string too_big(cfg.max_record_append_bytes_ + 1, 'X');
  EXPECT_FALSE(client.append("/append/limits", too_big).has_value());

  // No chunk should have been allocated by rejected client-side checks.
  gfs_master::GetFileChunksRequest req;
  req.set_path("/append/limits");
  req.set_start_chunk_index(0);
  req.set_count(4);
  EXPECT_EQ(master_state_->GetFileChunks(req).status(),
            gfs_master::MasterStatus::MASTER_NOT_FOUND);

  // Exact maximum size (CHUNK_SIZE / 4) must succeed at offset 0.
  const std::string max_ok = MakePattern(cfg.max_record_append_bytes_, 11);
  auto res = client.append("/append/limits", max_ok);
  ASSERT_TRUE(res.has_value()) << res.error().message;
  EXPECT_EQ(*res, 0u);

  auto read_back = client.read("/append/limits", 0, max_ok.size());
  ASSERT_TRUE(read_back.has_value()) << read_back.error().message;
  EXPECT_EQ(*read_back, max_ok);
}

TEST_F(RecordAppendTest, ExactFitAndOffByOnePadding) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  GfsClient client{master_endpoint_, cfg};

  // Case 1: Exact fit fills chunk 0 to CHUNK_SIZE without creating chunk 1.
  ASSERT_TRUE(client.create_file("/append/exact", 3).has_value());
  const std::string fill(cfg.chunk_size_bytes_ - 100, 'A');
  ASSERT_TRUE(client.write("/append/exact", 0, fill).has_value());

  const std::string fit_100 = MakePattern(100, 7);
  auto fit_res = client.append("/append/exact", fit_100);
  ASSERT_TRUE(fit_res.has_value()) << fit_res.error().message;
  EXPECT_EQ(*fit_res, cfg.chunk_size_bytes_ - 100);

  auto exact_chunks = GetAllChunkLocations("/append/exact");
  ASSERT_EQ(exact_chunks.size(), 1u);
  const std::uint64_t exact_handle = exact_chunks[0].chunk_handle();
  for (const auto &node : nodes_) {
    const std::string raw = ReadRawFile(ChunkDataPath(node, exact_handle));
    ASSERT_EQ(raw.size(), cfg.chunk_size_bytes_);
    EXPECT_EQ(raw.substr(cfg.chunk_size_bytes_ - 100, 100), fit_100);
  }

  // Case 2: Off-by-1 pads chunk 0 with 100 zero bytes and appends at chunk 1
  // offset 0 (file offset == CHUNK_SIZE).
  ASSERT_TRUE(client.create_file("/append/pad", 3).has_value());
  ASSERT_TRUE(client.write("/append/pad", 0, fill).has_value());

  const std::string overflow_101 = MakePattern(101, 29);
  auto pad_res = client.append("/append/pad", overflow_101);
  ASSERT_TRUE(pad_res.has_value()) << pad_res.error().message;
  EXPECT_EQ(*pad_res, cfg.chunk_size_bytes_);

  auto pad_chunks = GetAllChunkLocations("/append/pad");
  ASSERT_EQ(pad_chunks.size(), 2u);
  const std::string expected_zeros(100, '\0');
  for (const auto &node : nodes_) {
    const std::string raw0 =
        ReadRawFile(ChunkDataPath(node, pad_chunks[0].chunk_handle()));
    ASSERT_EQ(raw0.size(), cfg.chunk_size_bytes_);
    EXPECT_EQ(raw0.substr(cfg.chunk_size_bytes_ - 100, 100), expected_zeros);

    const std::string raw1 =
        ReadRawFile(ChunkDataPath(node, pad_chunks[1].chunk_handle()));
    ASSERT_EQ(raw1.size(), overflow_101.size());
    EXPECT_EQ(raw1, overflow_101);
  }
}

TEST_F(RecordAppendTest, EightConcurrentWritersCrossMultipleChunks) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  const std::string path = "/append/concurrent";
  GfsClient setup_client{master_endpoint_, cfg};
  ASSERT_TRUE(setup_client.create_file(path, 3).has_value());

  constexpr std::uint32_t kWriters = 8;
  constexpr std::uint32_t kRecordsPerWriter = 100;

  struct RecordResult {
    std::uint32_t writer_id{0};
    std::uint32_t seq{0};
    std::uint64_t file_offset{0};
    std::string encoded;
  };

  std::vector<std::vector<RecordResult>> per_writer(kWriters);
  std::vector<std::string> errors(kWriters);

  {
    std::vector<std::jthread> threads;
    threads.reserve(kWriters);
    for (std::uint32_t w = 0; w < kWriters; ++w) {
      threads.emplace_back([&, w]() {
        ClientOptions opts;
        opts.max_tier1_retries = 5;
        opts.max_tier2_retries = 8;
        GfsClient writer{master_endpoint_, cfg, opts};
        per_writer[w].reserve(kRecordsPerWriter);

        for (std::uint32_t seq = 0; seq < kRecordsPerWriter; ++seq) {
          // Vary lengths between 512 B and 3584 B (~2 KB avg -> ~1.6 MB total,
          // crossing 6-7 chunk boundaries for 256 KB chunks).
          const std::size_t payload_len =
              512u + ((w * 257u + seq * 503u) % 3073u);
          const std::string payload =
              MakePattern(payload_len, static_cast<std::uint8_t>(w * 19 + seq));
          std::string encoded = EncodeRecord(w, seq, payload);

          auto res = writer.append(path, encoded);
          if (!res) {
            errors[w] = "writer " + std::to_string(w) + " seq " +
                        std::to_string(seq) + ": " + res.error().message;
            return;
          }

          per_writer[w].push_back(RecordResult{.writer_id = w,
                                               .seq = seq,
                                               .file_offset = *res,
                                               .encoded = std::move(encoded)});
        }
      });
    }
  }

  for (std::uint32_t w = 0; w < kWriters; ++w) {
    ASSERT_TRUE(errors[w].empty()) << errors[w];
    ASSERT_EQ(per_writer[w].size(), kRecordsPerWriter);
  }

  auto chunks = GetAllChunkLocations(path);
  ASSERT_GE(chunks.size(), 4u) << "Expected appends to cross multiple chunks";

  // Load raw chunk files from every replica once for fast verification.
  std::vector<std::vector<std::string>> replica_raw(nodes_.size());
  for (std::size_t r = 0; r < nodes_.size(); ++r) {
    replica_raw[r].reserve(chunks.size());
    for (const auto &loc : chunks) {
      replica_raw[r].push_back(
          ReadRawFile(ChunkDataPath(nodes_[r], loc.chunk_handle())));
    }
  }

  // Pass 1: Verify no overlapping returned offsets and every returned offset
  // holds the exact intact record on ALL 3 replicas (Defined).
  std::vector<const RecordResult *> all_records;
  all_records.reserve(kWriters * kRecordsPerWriter);
  for (const auto &vec : per_writer) {
    for (const auto &rec : vec) {
      all_records.push_back(&rec);
    }
  }

  std::sort(all_records.begin(), all_records.end(),
            [](const RecordResult *a, const RecordResult *b) {
              return a->file_offset < b->file_offset;
            });

  for (std::size_t i = 0; i < all_records.size(); ++i) {
    const auto &rec = *all_records[i];
    if (i > 0) {
      const auto &prev = *all_records[i - 1];
      EXPECT_LE(prev.file_offset + prev.encoded.size(), rec.file_offset)
          << "Overlapping assigned offsets!";
    }

    const std::uint64_t chunk_idx = rec.file_offset / cfg.chunk_size_bytes_;
    const std::uint64_t chunk_off = rec.file_offset % cfg.chunk_size_bytes_;
    ASSERT_LT(chunk_idx, chunks.size());
    ASSERT_LE(chunk_off + rec.encoded.size(), cfg.chunk_size_bytes_);

    for (std::size_t r = 0; r < nodes_.size(); ++r) {
      const std::string &raw = replica_raw[r][chunk_idx];
      ASSERT_LE(chunk_off + rec.encoded.size(), raw.size())
          << "Replica " << nodes_[r].id << " missing record at chunk "
          << chunk_idx << " off " << chunk_off;
      EXPECT_EQ(raw.substr(chunk_off, rec.encoded.size()), rec.encoded)
          << "Replica " << nodes_[r].id << " mismatch for writer="
          << rec.writer_id << " seq=" << rec.seq;
    }

    // Also spot-check via client.read for every writer's first/last record.
    if (rec.seq == 0 || rec.seq == kRecordsPerWriter - 1) {
      auto read_res =
          setup_client.read(path, rec.file_offset, rec.encoded.size());
      ASSERT_TRUE(read_res.has_value()) << read_res.error().message;
      EXPECT_EQ(*read_res, rec.encoded);
    }
  }

  // Pass 2: Sequential scan of every replica confirming all 800 unique
  // (writer_id, seq) records appear at least once.
  const std::size_t expected_total = kWriters * kRecordsPerWriter;
  for (std::size_t r = 0; r < nodes_.size(); ++r) {
    std::set<std::pair<std::uint32_t, std::uint32_t>> seen;
    for (const auto &raw : replica_raw[r]) {
      ScanChunkForRecords(raw, seen);
    }
    EXPECT_EQ(seen.size(), expected_total)
        << "Replica " << nodes_[r].id << " missing records on sequential scan";
  }
}

TEST_F(RecordAppendTest, SecondaryFailureMidAppendRetriesAndRemainsDefined) {
  GfsConfig cfg = DefaultConfig();
  cfg.heartbeat_interval_ = 150ms;
  cfg.dead_server_timeout_ = 800ms;
  cfg.lease_timeout_ = 3s;
  StartCluster(3, cfg);

  ClientOptions opts;
  opts.max_tier1_retries = 2;
  opts.max_tier2_retries = 8;
  opts.tier1_backoff = 100ms;
  opts.tier2_backoff = 250ms;

  const std::string path = "/append/fail_retry";
  GfsClient client{master_endpoint_, cfg, opts};
  ASSERT_TRUE(client.create_file(path, 3).has_value());

  const std::string r1 = EncodeRecord(0, 0, MakePattern(1024, 3));
  auto r1_res = client.append(path, r1);
  ASSERT_TRUE(r1_res.has_value()) << r1_res.error().message;
  EXPECT_EQ(*r1_res, 0u);

  auto lease_opt = client.get_cached_lease(path, 0);
  ASSERT_TRUE(lease_opt.has_value());
  const std::string primary_ep = lease_opt->primary_endpoint;

  // Stop one Secondary chunkserver.
  int killed_idx = -1;
  for (std::size_t i = 0; i < nodes_.size(); ++i) {
    if (nodes_[i].server->advertised_endpoint() != primary_ep) {
      killed_idx = static_cast<int>(i);
      nodes_[i].server->stop();
      break;
    }
  }
  ASSERT_GE(killed_idx, 0);

  // Client should retry through failure, refresh lease after Master reaps the
  // dead Secondary, and succeed cleanly on the 2 surviving replicas.
  const std::string r2 = EncodeRecord(0, 1, MakePattern(1536, 9));
  auto r2_res = client.append(path, r2);
  ASSERT_TRUE(r2_res.has_value()) << r2_res.error().message;

  auto chunks = GetAllChunkLocations(path);
  ASSERT_EQ(chunks.size(), 1u);
  const std::uint64_t handle = chunks[0].chunk_handle();

  for (std::size_t i = 0; i < nodes_.size(); ++i) {
    if (static_cast<int>(i) == killed_idx) {
      continue;
    }
    const std::string raw = ReadRawFile(ChunkDataPath(nodes_[i], handle));
    ASSERT_LE(*r2_res + r2.size(), raw.size())
        << "Surviving replica " << nodes_[i].id << " too short";
    EXPECT_EQ(raw.substr(*r2_res, r2.size()), r2)
        << "Surviving replica " << nodes_[i].id << " missing retried record";
  }
}

TEST_F(RecordAppendTest, ClientFramedAppendAndReadRecordsSkipsPaddingAndDedupes) {
  const GfsConfig cfg = DefaultConfig();
  StartCluster(3, cfg);

  const std::string path = "/append/framed_client";
  GfsClient client{master_endpoint_, cfg};
  ASSERT_TRUE(client.create_file(path, 3).has_value());

  // Append 10 records of 40 KB each -> crosses multiple 256 KB chunks with
  // zero-padding at chunk boundaries.
  std::vector<std::string> expected;
  for (int i = 0; i < 10; ++i) {
    std::string payload = MakePattern(40 * kb_1, static_cast<std::uint8_t>(i * 13));
    auto res = client.append_record(path, payload);
    ASSERT_TRUE(res.has_value()) << res.error().message;
    expected.push_back(std::move(payload));
  }

  // Inject a duplicate of an encoded record directly into the file to verify
  // client.read_records() deduplicates retries cleanly.
  const std::string dup_frame = GfsClient::encode_record(999, 42, "hello-dup");
  ASSERT_TRUE(client.append(path, dup_frame).has_value());
  ASSERT_TRUE(client.append(path, dup_frame).has_value());
  expected.push_back("hello-dup");

  auto records_res = client.read_records(path);
  ASSERT_TRUE(records_res.has_value()) << records_res.error().message;
  ASSERT_EQ(records_res->size(), expected.size());
  for (std::size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ((*records_res)[i].payload, expected[i]);
  }
}

} // namespace
} // namespace gfs
