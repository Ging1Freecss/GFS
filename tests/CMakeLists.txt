find_package(GTest CONFIG REQUIRED)

add_executable(chunk_store_test
    chunk_store_test.cpp
)

target_link_libraries(chunk_store_test
    PRIVATE
    proto_lib
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

add_executable(namespace_test
    namespace_test.cpp
)

target_link_libraries(namespace_test
    PRIVATE
    proto_lib
    GTest::gtest
    GTest::gtest_main
)

add_executable(master_oplog_test
    master_oplog_test.cpp
)

target_link_libraries(master_oplog_test
    PRIVATE
    proto_lib
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

add_executable(master_state_test
    master_state_test.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_meta.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_ops.cpp
)

target_include_directories(master_state_test
    PRIVATE
    ${CMAKE_SOURCE_DIR}/Master
)

target_link_libraries(master_state_test
    PRIVATE
    proto_lib
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

add_executable(control_loop_test
    control_loop_test.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_server.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_meta.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_ops.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_handlers.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_client.cpp
)

target_include_directories(control_loop_test
    PRIVATE
    ${CMAKE_SOURCE_DIR}/Master
    ${CMAKE_SOURCE_DIR}/chunkserver
)

target_link_libraries(control_loop_test
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

add_executable(push_data_test
    push_data_test.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_handlers.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_client.cpp
)

target_include_directories(push_data_test
    PRIVATE
    ${CMAKE_SOURCE_DIR}/chunkserver
)

target_link_libraries(push_data_test
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

add_executable(mutation_test
    mutation_test.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_handlers.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_client.cpp
)

target_include_directories(mutation_test
    PRIVATE
    ${CMAKE_SOURCE_DIR}/chunkserver
)

target_link_libraries(mutation_test
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

add_executable(write_read_test
    write_read_test.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_server.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_meta.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_ops.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_handlers.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_client.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_write.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_append.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_read.cpp
)

target_include_directories(write_read_test
    PRIVATE
    ${CMAKE_SOURCE_DIR}/Master
    ${CMAKE_SOURCE_DIR}/chunkserver
    ${CMAKE_SOURCE_DIR}/client
)

target_link_libraries(write_read_test
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

add_executable(record_append_test
    record_append_test.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_server.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_meta.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_ops.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_handlers.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_client.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_write.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_append.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_read.cpp
)

target_include_directories(record_append_test
    PRIVATE
    ${CMAKE_SOURCE_DIR}/Master
    ${CMAKE_SOURCE_DIR}/chunkserver
    ${CMAKE_SOURCE_DIR}/client
)

target_link_libraries(record_append_test
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

add_executable(snapshot_cow_test
    snapshot_cow_test.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_server.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_meta.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_ops.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_handlers.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_client.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_write.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_append.cpp
    ${CMAKE_SOURCE_DIR}/client/gfs_client_read.cpp
)

target_include_directories(snapshot_cow_test
    PRIVATE
    ${CMAKE_SOURCE_DIR}/Master
    ${CMAKE_SOURCE_DIR}/chunkserver
    ${CMAKE_SOURCE_DIR}/client
)

target_link_libraries(snapshot_cow_test
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    GTest::gtest
    GTest::gtest_main
    absl::crc32c
)

include(GoogleTest)
gtest_discover_tests(chunk_store_test)
gtest_discover_tests(namespace_test)
gtest_discover_tests(master_oplog_test)
gtest_discover_tests(master_state_test)
gtest_discover_tests(control_loop_test)
gtest_discover_tests(push_data_test)
gtest_discover_tests(mutation_test)
gtest_discover_tests(write_read_test)
gtest_discover_tests(record_append_test)
gtest_discover_tests(snapshot_cow_test)
