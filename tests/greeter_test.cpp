#include "client.hpp"
#include "helloworld.pb.h"
#include "server.hpp"

#include <gtest/gtest.h>

#include <string>
#include <thread>

namespace {

TEST(ProtoSmokeTest, HelloWorldSerializationRoundTrip) {
  helloworld::HelloRequest req;
  req.set_name("GFS");

  const std::string serialized = req.SerializeAsString();
  ASSERT_FALSE(serialized.empty());

  helloworld::HelloRequest parsed;
  ASSERT_TRUE(parsed.ParseFromString(serialized));
  EXPECT_EQ(parsed.name(), "GFS");
}

TEST(GreeterRpcTest, AsyncSayHelloRoundTrip) {
  GreeterServer server{"127.0.0.1:0"};
  ASSERT_GT(server.port(), 0);

  std::jthread server_thread([&server]() { server.run(); });

  const std::string endpoint = "127.0.0.1:" + std::to_string(server.port());
  GreeterClient client{endpoint};

  std::string reply;
  ASSERT_TRUE(client.say_hello("GFS", reply));
  EXPECT_EQ(reply, "Hello GFS from Boost.Asio gRPC server!");

  std::string second_reply;
  ASSERT_TRUE(client.say_hello("ChunkServer", second_reply));
  EXPECT_EQ(second_reply, "Hello ChunkServer from Boost.Asio gRPC server!");

  server.stop();
}

} // namespace
