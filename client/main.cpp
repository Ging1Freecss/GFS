#include "common/gfs_config.hpp"
#include "gfs_client.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string>
#include <vector>

namespace {

auto json_escape(std::string_view s) -> std::string {
  std::string out;
  out.reserve(s.size() + 2);
  for (char c : s) {
    switch (c) {
    case '"':
      out += "\\\"";
      break;
    case '\\':
      out += "\\\\";
      break;
    case '\n':
      out += "\\n";
      break;
    case '\r':
      out += "\\r";
      break;
    case '\t':
      out += "\\t";
      break;
    default:
      out.push_back(c);
      break;
    }
  }
  return out;
}

void print_usage() {
  std::cerr
      << "Usage: client [-m master_endpoint] [--chunk-size bytes]\n"
      << "              [--checksum-block-size bytes] [--lease-timeout-ms ms]\n"
      << "              [--dead-timeout-ms ms] [--hb-interval-ms ms] [--rf n]\n"
      << "              <command> [args...]\n\n"
      << "Commands:\n"
      << "  mkdir <path>\n"
      << "  create <path> [rf]\n"
      << "  delete <path>\n"
      << "  snapshot <src_path> <dst_path>\n"
      << "  write <path> <offset> <file>\n"
      << "  append-record <path> <text>\n"
      << "  read <path> <offset> <length>\n"
      << "  read-records <path>\n";
}

} // namespace

int main(int argc, const char **argv) {
  std::string master_endpoint = "127.0.0.1:50051";
  gfs::GfsConfig cfg;
  std::size_t chunk_size = cfg.chunk_size_bytes_;
  std::size_t checksum_block_size = cfg.checksum_block_size_bytes_;

  std::vector<std::string> positional;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if ((arg == "-m" || arg == "--master") && i + 1 < argc) {
      master_endpoint = argv[++i];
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
      print_usage();
      return 0;
    } else if (arg.starts_with("--")) {
      std::cerr << "Unknown flag: " << arg << "\n";
      return 1;
    } else {
      positional.push_back(arg);
    }
  }

  if (positional.empty()) {
    print_usage();
    return 1;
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

  gfs::GfsClient client{master_endpoint, final_cfg};
  const std::string &cmd = positional[0];
  int exit_code = 0;

  if (cmd == "mkdir") {
    if (positional.size() < 2) {
      print_usage();
      client.stop();
      return 1;
    }
    auto res = client.mkdir(positional[1]);
    if (!res) {
      std::cout << "{\"ok\":false,\"error\":\""
                << json_escape(res.error().message) << "\"}\n";
      exit_code = 1;
    } else {
      std::cout << "{\"ok\":true,\"path\":\"" << json_escape(positional[1])
                << "\"}\n";
    }
  } else if (cmd == "delete") {
    if (positional.size() < 2) {
      print_usage();
      client.stop();
      return 1;
    }
    auto res = client.delete_file(positional[1]);
    if (!res) {
      std::cout << "{\"ok\":false,\"error\":\""
                << json_escape(res.error().message) << "\"}\n";
      exit_code = 1;
    } else {
      std::cout << "{\"ok\":true,\"path\":\"" << json_escape(positional[1])
                << "\"}\n";
    }
  } else if (cmd == "snapshot") {
    if (positional.size() < 3) {
      print_usage();
      client.stop();
      return 1;
    }
    auto res = client.snapshot(positional[1], positional[2]);
    if (!res) {
      std::cout << "{\"ok\":false,\"error\":\""
                << json_escape(res.error().message) << "\"}\n";
      exit_code = 1;
    } else {
      std::cout << "{\"ok\":true,\"src\":\"" << json_escape(positional[1])
                << "\",\"dst\":\"" << json_escape(positional[2]) << "\"}\n";
    }
  } else if (cmd == "create") {
    if (positional.size() < 2) {
      print_usage();
      client.stop();
      return 1;
    }
    const std::int64_t rf =
        positional.size() >= 3 ? std::stoll(positional[2]) : 0;
    auto res = client.create_file(positional[1], rf);
    if (!res) {
      std::cout << "{\"ok\":false,\"error\":\""
                << json_escape(res.error().message) << "\"}\n";
      exit_code = 1;
    } else {
      std::cout << "{\"ok\":true,\"path\":\"" << json_escape(positional[1])
                << "\"}\n";
    }
  } else if (cmd == "write") {
    if (positional.size() < 4) {
      print_usage();
      client.stop();
      return 1;
    }
    const std::uint64_t offset = std::stoull(positional[2]);
    std::ifstream in{positional[3], std::ios::binary};
    if (!in.is_open()) {
      std::cout << "{\"ok\":false,\"error\":\"failed to open input file\"}\n";
      client.stop();
      return 1;
    }
    const std::string data{std::istreambuf_iterator<char>(in),
                           std::istreambuf_iterator<char>()};
    auto res = client.write(positional[1], offset, data);
    if (!res) {
      std::cout << "{\"ok\":false,\"error\":\""
                << json_escape(res.error().message) << "\"}\n";
      exit_code = 1;
    } else {
      std::cout << "{\"ok\":true,\"offset\":" << offset
                << ",\"bytes\":" << data.size() << "}\n";
    }
  } else if (cmd == "append-record") {
    if (positional.size() < 3) {
      print_usage();
      client.stop();
      return 1;
    }
    auto res = client.append_record(positional[1], positional[2]);
    if (!res) {
      std::cout << "{\"ok\":false,\"error\":\""
                << json_escape(res.error().message) << "\"}\n";
      exit_code = 1;
    } else {
      std::cout << "{\"ok\":true,\"offset\":" << *res
                << ",\"bytes\":" << positional[2].size() << "}\n";
    }
  } else if (cmd == "read") {
    if (positional.size() < 4) {
      print_usage();
      client.stop();
      return 1;
    }
    const std::uint64_t offset = std::stoull(positional[2]);
    const std::uint64_t length = std::stoull(positional[3]);
    auto res = client.read(positional[1], offset, length);
    if (!res) {
      std::cout << "{\"ok\":false,\"error\":\""
                << json_escape(res.error().message) << "\"}\n";
      exit_code = 1;
    } else {
      std::cout << "{\"ok\":true,\"offset\":" << offset
                << ",\"bytes\":" << res->size() << ",\"data\":\""
                << json_escape(*res) << "\"}\n";
    }
  } else if (cmd == "read-records") {
    if (positional.size() < 2) {
      print_usage();
      client.stop();
      return 1;
    }
    auto res = client.read_records(positional[1]);
    if (!res) {
      std::cout << "{\"ok\":false,\"error\":\""
                << json_escape(res.error().message) << "\"}\n";
      exit_code = 1;
    } else {
      std::cout << "{\"ok\":true,\"count\":" << res->size() << ",\"records\":[";
      for (std::size_t i = 0; i < res->size(); ++i) {
        if (i > 0) {
          std::cout << ",";
        }
        const auto &r = (*res)[i];
        std::cout << "{\"writer_id\":" << r.writer_id << ",\"seq\":" << r.seq
                  << ",\"offset\":" << r.file_offset << ",\"payload\":\""
                  << json_escape(r.payload) << "\"}";
      }
      std::cout << "]}\n";
    }
  } else {
    std::cerr << "Unknown command: " << cmd << "\n";
    print_usage();
    exit_code = 1;
  }

  client.stop();
  return exit_code;
}
