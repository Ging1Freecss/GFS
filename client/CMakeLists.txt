add_executable(client
    main.cpp
    gfs_client.cpp
    gfs_client_write.cpp
    gfs_client_append.cpp
    gfs_client_read.cpp
    gfs_client.hpp
)

target_link_libraries(client
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    absl::crc32c
)

add_executable(gfs_trace_demo
    demo_trace.cpp
    gfs_client.cpp
    gfs_client_write.cpp
    gfs_client_append.cpp
    gfs_client_read.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_server.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_meta.cpp
    ${CMAKE_SOURCE_DIR}/Master/master_state_ops.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_handlers.cpp
    ${CMAKE_SOURCE_DIR}/chunkserver/chunkserver_client.cpp
)

target_include_directories(gfs_trace_demo
    PRIVATE
    ${CMAKE_SOURCE_DIR}/Master
    ${CMAKE_SOURCE_DIR}/chunkserver
    ${CMAKE_SOURCE_DIR}/client
)

target_link_libraries(gfs_trace_demo
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    absl::crc32c
)
