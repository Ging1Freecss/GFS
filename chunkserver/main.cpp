#include "chunkserver.hpp"
#include "common/gfs_config.hpp"

#include <chrono>
#include <cstddef>
#include <exception>
#include <filesystem>
#include <iostream>
#include <string>

int main(int argc, const char **argv) {
  std::string server_id = "cs1";
  std::string rack_id = "rack-1";
  std::string host = "127.0.0.1";
  std::string port = "50052";
  std::string master_endpoint = "127.0.0.1:50051";
  std::filesystem::path data_dir = "/tmp/gfs_chunkserver";
  std::size_t num_threads = 4;

  gfs::GfsConfig cfg;
  std::size_t chunk_size = cfg.chunk_size_bytes_;
  std::size_t checksum_block_size = cfg.checksum_block_size_bytes_;

  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if ((arg == "-i" || arg == "--id") && i + 1 < argc) {
      server_id = argv[++i];
    } else if ((arg == "-r" || arg == "--rack") && i + 1 < argc) {
      rack_id = argv[++i];
    } else if ((arg == "-h" || arg == "--host") && i + 1 < argc) {
      host = argv[++i];
    } else if ((arg == "-p" || arg == "--port") && i + 1 < argc) {
      port = argv[++i];
    } else if ((arg == "-m" || arg == "--master") && i + 1 < argc) {
      master_endpoint = argv[++i];
    } else if ((arg == "-d" || arg == "--data-dir") && i + 1 < argc) {
      data_dir = argv[++i];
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
    } else if (arg == "--help") {
      std::cout << "Usage: chunkserver [-i server_id] [-r rack_id] [-h host]\n"
                << "                   [-p port] [-m master_endpoint] [-d data_dir]\n"
                << "                   [-t threads] [--chunk-size bytes]\n"
                << "                   [--checksum-block-size bytes]\n"
                << "                   [--lease-timeout-ms ms] [--dead-timeout-ms ms]\n"
                << "                   [--hb-interval-ms ms] [--rf n]\n";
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

  const std::string listen_addr = host + ":" + port;
  try {
    std::filesystem::create_directories(data_dir);
    auto server = gfs::Chunkserver::create(server_id, rack_id, data_dir,
                                           listen_addr, master_endpoint,
                                           final_cfg, num_threads,
                                           /*register_signals=*/true);
    std::cout << "[Chunkserver] id=" << server->server_id()
              << " rack=" << rack_id
              << " endpoint=" << server->advertised_endpoint()
              << " master=" << master_endpoint << " data_dir=" << data_dir
              << " chunk_size=" << final_cfg.chunk_size_bytes_ << std::endl;
    server->run();
  } catch (const std::exception &e) {
    std::cerr << "[Chunkserver] Fatal error: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
