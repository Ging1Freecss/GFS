#include "common/gfs_config.hpp"
#include "master_server.hpp"
#include "master_state.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>

int main(int argc, const char **argv) {
  std::string host = "127.0.0.1";
  std::string port = "50051";
  std::filesystem::path state_dir = "/tmp/gfs_master";
  std::size_t num_threads = 4;

  gfs::GfsConfig cfg;
  std::int64_t watchdog_ms = -1;

  std::size_t chunk_size = cfg.chunk_size_bytes_;
  std::size_t checksum_block_size = cfg.checksum_block_size_bytes_;

  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if ((arg == "-p" || arg == "--port") && i + 1 < argc) {
      port = argv[++i];
    } else if ((arg == "-h" || arg == "--host") && i + 1 < argc) {
      host = argv[++i];
    } else if ((arg == "-d" || arg == "--state-dir") && i + 1 < argc) {
      state_dir = argv[++i];
    } else if ((arg == "-t" || arg == "--threads") && i + 1 < argc) {
      num_threads = std::stoul(argv[++i]);
    } else if (arg == "--chunk-size" && i + 1 < argc) {
      chunk_size = std::stoull(argv[++i]);
    } else if (arg == "--checksum-block-size" && i + 1 < argc) {
      checksum_block_size = std::stoull(argv[++i]);
    } else if (arg == "--lease-timeout-ms" && i + 1 < argc) {
      cfg.lease_timeout_ = std::chrono::milliseconds(std::stoll(argv[++i]));
    } else if (arg == "--dead-timeout-ms" && i + 1 < argc) {
      cfg.dead_server_timeout_ =
          std::chrono::milliseconds(std::stoll(argv[++i]));
    } else if (arg == "--hb-interval-ms" && i + 1 < argc) {
      cfg.heartbeat_interval_ =
          std::chrono::milliseconds(std::stoll(argv[++i]));
    } else if (arg == "--rf" && i + 1 < argc) {
      cfg.replication_factor_ = std::stoull(argv[++i]);
    } else if (arg == "--watchdog-ms" && i + 1 < argc) {
      watchdog_ms = std::stoll(argv[++i]);
    } else if (arg == "--help") {
      std::cout
          << "Usage: master [-h host] [-p port] [-d state_dir] [-t threads]\n"
          << "              [--chunk-size bytes] [--checksum-block-size bytes]\n"
          << "              [--lease-timeout-ms ms] [--dead-timeout-ms ms]\n"
          << "              [--hb-interval-ms ms] [--watchdog-ms ms] [--rf n]\n";
      return 0;
    } else {
      std::cerr << "Unknown argument: " << arg << "\n";
      return 1;
    }
  }

  gfs::GfsConfig final_cfg{chunk_size,
                           checksum_block_size,
                           cfg.lease_timeout_,
                           cfg.heartbeat_interval_,
                           cfg.dead_server_timeout_,
                           cfg.replication_factor_,
                           cfg.mutation_cache_max_bytes_,
                           cfg.mutation_cache_ttl_,
                           cfg.hidden_file_retention_};

  const auto watchdog_interval =
      watchdog_ms > 0
          ? std::chrono::milliseconds(watchdog_ms)
          : std::clamp(final_cfg.dead_server_timeout_ / 4,
                       std::chrono::milliseconds{50},
                       std::chrono::milliseconds{1000});

  const std::string listen_addr = host + ":" + port;
  try {
    std::filesystem::create_directories(state_dir);
    auto state = std::make_shared<gfs::MasterState>(state_dir, final_cfg);
    if (auto rec = state->Recover(); !rec) {
      std::cerr << "[Master] Warning: Recover() returned status="
                << static_cast<int>(rec.error()) << "\n";
    }

    auto server = gfs::MasterServer::create(listen_addr, state, num_threads,
                                            /*register_signals=*/true,
                                            watchdog_interval);
    std::cout << "[Master] Listening on " << host << ":" << server->port()
              << " state_dir=" << state_dir
              << " chunk_size=" << final_cfg.chunk_size_bytes_
              << " lease_ms=" << final_cfg.lease_timeout_.count()
              << " dead_ms=" << final_cfg.dead_server_timeout_.count()
              << " watchdog_ms=" << watchdog_interval.count()
              << " rf=" << final_cfg.replication_factor_ << std::endl;
    server->run();
  } catch (const std::exception &e) {
    std::cerr << "[Master] Fatal error: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
