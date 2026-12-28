add_executable(client
    main.cpp
    gfs_client.cpp
    gfs_client.hpp
)

target_link_libraries(client
    PRIVATE
    proto_lib
    asio-grpc::asio-grpc
    Boost::asio
)
