#include "gfs_client.hpp"

#include <iostream>
#include <string>

int main(int argc, const char **argv) {
  const std::string master_endpoint =
      (argc >= 2) ? argv[1] : "127.0.0.1:50051";

  gfs::GfsClient client{master_endpoint};
  std::cout << "[GfsClient] Initialized client_id=" << client.client_id()
            << " master=" << master_endpoint << '\n';

  client.stop();
  return 0;
}
