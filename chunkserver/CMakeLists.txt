add_executable(chunkserver
    main.cpp
    chunkserver.cpp
    chunkserver_handlers.cpp
    chunkserver_client.cpp
)

target_include_directories(chunkserver
    PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)

target_link_libraries(chunkserver
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    absl::crc32c
)
