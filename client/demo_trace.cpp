#include "chunkserver.hpp"
#include "common/gfs_config.hpp"
#include "gfs_client.hpp"
#include "master_server.hpp"
#include "master_state.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace std::chrono_literals;

struct ChunkNode {
  std::string id;
  std::filesystem::path dir;
  std::shared_ptr<gfs::Chunkserver> server;
  std::jthread thread;
};

auto run_write_read_trace_demo() -> int {
  const auto demo_dir =
      std::filesystem::temp_directory_path() /
      ("gfs_trace_demo_" +
       std::to_string(
           std::chrono::steady_clock::now().time_since_epoch().count()));
  std::filesystem::create_directories(demo_dir);

  gfs::GfsConfig cfg;
  cfg.chunk_size_bytes_ = 256 * gfs::kb_1;
  cfg.checksum_block_size_bytes_ = 64 * gfs::kb_1;
  cfg.mutation_cache_max_bytes_ = 16 * gfs::mb_1;
  cfg.mutation_cache_ttl_ = 30s;
  cfg.heartbeat_interval_ = 200ms;
  cfg.lease_timeout_ = 10s;
  cfg.dead_server_timeout_ = 10s;
  cfg.replication_factor_ = 3;

  auto master_state = std::make_shared<gfs::MasterState>(demo_dir / "master", cfg);
  auto master_server = gfs::MasterServer::create("127.0.0.1:0", master_state, 2,
                                                 /*register_signals=*/false,
                                                 200ms);
  std::jthread master_thread([srv = master_server]() { srv->run(); });
  const std::string master_ep =
      "127.0.0.1:" + std::to_string(master_server->port());

  std::vector<ChunkNode> nodes;
  nodes.reserve(3);
  for (int i = 0; i < 3; ++i) {
    ChunkNode n;
    n.id = "cs" + std::to_string(i + 1);
    n.dir = demo_dir / n.id;
    n.server = gfs::Chunkserver::create(n.id, "rack-" + std::to_string(i + 1),
                                        n.dir, "127.0.0.1:0", master_ep, cfg, 2,
                                        /*register_signals=*/false);
    n.thread = std::jthread([srv = n.server]() { srv->run(); });
    nodes.push_back(std::move(n));
  }

  // Wait for all 3 chunkservers to register via initial heartbeat.
  while (master_state->AliveServerCount() < 3) {
    std::this_thread::sleep_for(20ms);
  }
  (void)master_state->Mkdir("/demo");

  gfs::GfsClient client{master_ep, cfg};
  const std::string path = "/demo/sample.bin";

  std::cout << "\n=== 1. CREATE FILE ===\n";
  if (auto r = client.create_file(path, 3); !r) {
    std::cerr << "create_file failed: " << r.error().message << "\n";
    return 1;
  }

  // 300 KB payload (crosses 256 KB chunk boundary -> chunk 0 + chunk 1)
  std::string payload(300 * gfs::kb_1, '\0');
  for (std::size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>((i * 31u + 7u) & 0xFFu);
  }

  std::cout << "\n=== 2. WRITE (" << payload.size() << " bytes) ===\n";
  if (auto r = client.write(path, 0, payload); !r) {
    std::cerr << "write failed: " << r.error().message << "\n";
    return 1;
  }

  std::cout << "\n=== 3. READ (" << payload.size() << " bytes) ===\n";
  auto read_res = client.read(path, 0, payload.size());
  if (!read_res) {
    std::cerr << "read failed: " << read_res.error().message << "\n";
    return 1;
  }

  std::cout << "\n=== 4. VERIFY ===\n";
  const bool match = (*read_res == payload);
  std::cout << (match ? "OK: read data matches written data byte-for-byte ("
                      : "MISMATCH: read data differs (")
            << read_res->size() << " bytes)\n";

  client.stop();
  for (auto &n : nodes) {
    if (n.server) {
      n.server->stop();
    }
  }
  master_server->stop();

  std::error_code ec;
  std::filesystem::remove_all(demo_dir, ec);
  return match ? 0 : 1;
}

} // namespace

int main() { return run_write_read_trace_demo(); }
