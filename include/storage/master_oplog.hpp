#pragma once

#include "common/endian_helper.hpp"
#include "common/gfs_config.hpp"
#include "gfs_master_oplog.pb.h"
#include "storage/chunk_store.hpp"
#include "storage/error.hpp"
#include <absl/crc/crc32c.h>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
namespace gfs {
class MasterOpLog {
private:
  std::filesystem::path state_dir_;
  std::filesystem::path checkpoint_path_;
  std::uint64_t current_seq_{1};
  int fd_{-1};
  mutable std::mutex oplog_mutex_;
  bool sync_on_write_{true};

  using magic_type = std::uint32_t;
  using formate_ver_type = std::uint32_t;
  magic_type kMetaMagic = 0x4746534D;
  formate_ver_type kMetaFormatVersion = 1;

  auto OpenSegment(std::uint64_t seq) -> std::expected<void, StorageError>;

  auto WriteAll(int fd, const void *data, std::size_t size)
      -> std::expected<void, StorageError>;

  auto ReadExact(int fd, std::size_t size)
      -> std::expected<std::string, StorageError>;

  auto PreadExact(int fd, std::size_t size, off_t offset)
      -> std::expected<std::string, StorageError>;

public:
  MasterOpLog(std::filesystem::path state_dir) : state_dir_(state_dir) {
    checkpoint_path_ = state_dir_ / "checkpoint.bin";
  }

  auto Append(const gfs_master::OpLogEntry &op_log)
      -> std::expected<void, StorageError>;

  auto RotateToNextSeq() -> std::expected<uint64_t, StorageError>;

  using ReplayCallback = std::function<std::expected<void, StorageError>(
      const gfs_master::OpLogEntry &)>;
  auto ReplaySegment(std::uint64_t seq, const ReplayCallback &on_entry)
      -> std::expected<void, StorageError>;

  auto SaveCheckpoint(const gfs_master::MasterCheckpoint &check_point)
      -> std::expected<void, StorageError>;

  auto GetOpLogPath(std::uint64_t seq) const -> std::filesystem::path {
    return state_dir_ / ("oplog_" + std::to_string(seq) + ".bin");
  }
};

inline auto MasterOpLog::WriteAll(int fd, const void *data, std::size_t size)
    -> std::expected<void, StorageError> {
  const auto *ptr = static_cast<const uint8_t *>(data);
  size_t remaining = size;

  while (remaining > 0) {
    ssize_t written = ::write(fd, ptr, remaining);
    if (written < 0) {
      if (errno == EINTR) {
        continue; // Interrupted by a signal; retry
      }
      return std::unexpected(StorageError::IoError);
    }
    ptr += written;
    remaining -= written;
  }

  // Flush kernel page cache to physical storage
  if (::fsync(fd) < 0) {
    return std::unexpected(StorageError::IoError);
  }

  return {};
}

inline auto MasterOpLog::ReadExact(int fd, std::size_t size)
    -> std::expected<std::string, StorageError> {

  std::string data_to_return;
  data_to_return.resize(size);

  std::size_t remaining = size;
  std::size_t cursor = 0;
  while (remaining > 0) {

    ssize_t n = ::read(fd, data_to_return.data() + cursor, remaining);
    if (n > 0) {
      remaining -= n;
      cursor += n;
    } else if (n == 0) {
      data_to_return.resize(cursor);
      return data_to_return;
    } else {
      if (errno == EINTR) {
        continue; // Interrupted by signal; retry
      }
      return std::unexpected(StorageError::IoError);
    }
  }

  return data_to_return;
}

inline auto MasterOpLog::PreadExact(int fd, std::size_t size, off_t offset)
    -> std::expected<std::string, StorageError> {

  std::string data_to_return;
  data_to_return.resize(size);

  std::size_t remaining = size;

  off_t curr_offset = offset;
  std::size_t cursor = 0;
  while (remaining > 0) {

    ssize_t n =
        ::pread(fd, data_to_return.data() + cursor, remaining, curr_offset);
    if (n > 0) {
      remaining -= n;
      curr_offset += n;
      cursor += n;
    } else if (n == 0) {
      data_to_return.resize(cursor);
      return data_to_return;
    } else {
      if (errno == EINTR) {
        continue; // Interrupted by signal; retry
      }
      return std::unexpected(StorageError::IoError);
    }
  }

  return data_to_return;
}

inline auto MasterOpLog::OpenSegment(std::uint64_t seq)
    -> std::expected<void, StorageError> {
  if (fd_ != -1) {
    ::close(fd_);
    fd_ = -1;
  }

  // open the file
  int new_fd = ::open(GetOpLogPath(seq).c_str(),
                      O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0644);

  if (new_fd < 0) {
    return std::unexpected(StorageError::IoError);
  }

  // posix data structure that holds
  // size, permissions, timestamps, and identity on disk.
  struct stat st;
  ::fstat(new_fd, &st);

  if (st.st_size == 0) {
    std::string frame;
    frame.reserve(sizeof(magic_type) + sizeof(formate_ver_type));
    auto m = to_little_endian_32(kMetaMagic);
    auto f = to_little_endian_32(kMetaFormatVersion);
    frame.append(reinterpret_cast<char *>(&m), sizeof(magic_type));
    frame.append(reinterpret_cast<char *>(&f), sizeof(formate_ver_type));

    auto res =
        WriteAll(new_fd, reinterpret_cast<void *>(frame.data()), frame.size());
    if (!res)
      return std::unexpected(StorageError::IoError);
  } else if (st.st_size > 0 && st.st_size < 8) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  auto hdr_res =
      PreadExact(new_fd, sizeof(magic_type) + sizeof(formate_ver_type), 0);
  if (!hdr_res) {
    ::close(new_fd);
    return std::unexpected(hdr_res.error());
  }
  if (hdr_res->size() < sizeof(magic_type) + sizeof(formate_ver_type)) {
    ::close(new_fd);
    return std::unexpected(StorageError::MetaCorrupted);
  }

  magic_type magic_le = 0;
  formate_ver_type ver_le = 0;
  std::memcpy(&magic_le, hdr_res->data(), sizeof(magic_le));
  std::memcpy(&ver_le, hdr_res->data() + sizeof(magic_le), sizeof(ver_le));

  if (from_little_endian_32(magic_le) != kMetaMagic ||
      from_little_endian_32(ver_le) != kMetaFormatVersion) {
    ::close(new_fd);
    return std::unexpected(StorageError::MetaCorrupted);
  }

  fd_ = new_fd;
  current_seq_ = seq;
  return {};
}

inline auto MasterOpLog::Append(const gfs_master::OpLogEntry &op_log)
    -> std::expected<void, StorageError> {
  if (op_log.op_case() == gfs_master::OpLogEntry::OP_NOT_SET) {
    return std::unexpected(StorageError::InvalidArgument);
  }
  std::string payload{};
  op_log.SerializeToString(&payload);

  if (!op_log.SerializeToString(&payload) || payload.empty()) {
    return std::unexpected(StorageError::InvalidArgument);
  }

  if (payload.size() >= (16 * gfs::mb_1)) {
    return std::unexpected(StorageError::PayloadTooLarge);
  }

  uint32_t len_le = to_little_endian_32(static_cast<uint32_t>(payload.size()));
  uint32_t crc_le =
      to_little_endian_32(static_cast<uint32_t>(absl::ComputeCrc32c(payload)));

  std::string frame;
  frame.reserve(2 * sizeof(uint32_t) + payload.size());
  frame.append(reinterpret_cast<char *>(&len_le), sizeof(len_le));
  frame.append(reinterpret_cast<char *>(&crc_le), sizeof(crc_le));
  frame.append(payload.data(), payload.size());

  std::unique_lock<std::mutex> lk{oplog_mutex_};

  if (auto res = OpenSegment(current_seq_); !res) {
    return std::unexpected(res.error());
  }

  if (auto res = WriteAll(fd_, frame.data(), frame.size()); !res) {
    return std::unexpected(res.error());
  }

  return {};
}
} // namespace gfs