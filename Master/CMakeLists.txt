add_executable(master
    main.cpp
    master_server.cpp
    master_state_meta.cpp
    master_state_ops.cpp
)

target_include_directories(master
    PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)

target_link_libraries(master
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
    absl::crc32c
)
