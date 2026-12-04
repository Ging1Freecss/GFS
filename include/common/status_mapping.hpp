#pragma once

#include "gfs_chunkserver.pb.h"
#include "storage/error.hpp"
#include <grpcpp/support/status.h>
#include <string>
#include <string_view>

namespace gfs {

[[nodiscard]] constexpr auto to_mutation_status(StorageError err) noexcept
    -> gfs_chunkserver::MutationStatus {
  switch (err) {
  case StorageError::ChunkNotFound:
    return gfs_chunkserver::MutationStatus::CHUNK_NOT_FOUND;
  case StorageError::StaleVersion:
    return gfs_chunkserver::MutationStatus::STALE_VERSION;
  case StorageError::ChecksumMismatch:
  case StorageError::IoError:
  case StorageError::RenameFailed:
  case StorageError::MetaCorrupted:
    return gfs_chunkserver::MutationStatus::IO_ERROR;
  case StorageError::InvalidArgument:
  case StorageError::OffsetOutOfBounds:
  case StorageError::PayloadTooLarge:
    return gfs_chunkserver::MutationStatus::INVALID_ARGUMENT;
  case StorageError::ChunkFull:
    return gfs_chunkserver::MutationStatus::CHUNK_FULL_RETRY_NEXT;
  case StorageError::BufferExpired:
    return gfs_chunkserver::MutationStatus::BUFFER_EXPIRED;
  case StorageError::CacheBusy:
    return gfs_chunkserver::MutationStatus::REPLICA_FAILED;
  }
  return gfs_chunkserver::MutationStatus::IO_ERROR;
}

[[nodiscard]] inline auto to_grpc_status(StorageError err,
                                         std::string_view detail = {})
    -> grpc::Status {
  const std::string msg =
      detail.empty() ? std::string{to_string(err)}
                     : std::string{to_string(err)} + ": " + std::string{detail};

  switch (err) {
  case StorageError::ChunkNotFound:
  case StorageError::BufferExpired:
    return {grpc::StatusCode::NOT_FOUND, msg};
  case StorageError::StaleVersion:
  case StorageError::ChunkFull:
    return {grpc::StatusCode::FAILED_PRECONDITION, msg};
  case StorageError::ChecksumMismatch:
  case StorageError::IoError:
  case StorageError::RenameFailed:
  case StorageError::MetaCorrupted:
    return {grpc::StatusCode::DATA_LOSS, msg};
  case StorageError::InvalidArgument:
  case StorageError::OffsetOutOfBounds:
  case StorageError::PayloadTooLarge:
    return {grpc::StatusCode::INVALID_ARGUMENT, msg};
  case StorageError::CacheBusy:
    return {grpc::StatusCode::RESOURCE_EXHAUSTED, msg};
  }
  return {grpc::StatusCode::INTERNAL, msg};
}

} // namespace gfs
