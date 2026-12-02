#pragma once

#include <string_view>

namespace gfs {

enum class StorageError {
  ChunkNotFound,
  StaleVersion,
  ChecksumMismatch,
  IoError,
  InvalidArgument,
  OffsetOutOfBounds,
  ChunkFull,
  RenameFailed,
  MetaCorrupted,
};

[[nodiscard]] constexpr auto to_string(StorageError err) noexcept
    -> std::string_view {
  switch (err) {
  case StorageError::ChunkNotFound:
    return "Chunk not found";
  case StorageError::StaleVersion:
    return "Stale chunk version";
  case StorageError::ChecksumMismatch:
    return "Chunk block checksum mismatch";
  case StorageError::IoError:
    return "Disk I/O error";
  case StorageError::InvalidArgument:
    return "Invalid storage argument";
  case StorageError::OffsetOutOfBounds:
    return "Offset or range out of chunk bounds";
  case StorageError::ChunkFull:
    return "Chunk capacity reached";
  case StorageError::RenameFailed:
    return "Atomic file rename failed";
  case StorageError::MetaCorrupted:
    return "Chunk metadata file corrupted";
  }
  return "Unknown storage error";
}

} // namespace gfs
