#pragma once

#include "common/endian_helper.hpp"
#include "common/gfs_config.hpp"
#include "gfs_master_oplog.pb.h"
#include "storage/atomic_file.hpp"
#include "storage/error.hpp"
#include <absl/crc/crc32c.h>
#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <vector>
namespace gfs {

inline auto closer = [](int *fd) {
  if (fd != nullptr && (*fd) >= 0) {
    ::close(*fd);
  }

  delete fd;
};

class MasterOpLog {
private:
  using FdPtr = std::unique_ptr<int, decltype(closer)>;

  std::filesystem::path state_dir_;
  std::filesystem::path checkpoint_path_;
  std::uint64_t current_seq_{1};
  FdPtr fd_{nullptr};
  mutable std::mutex oplog_mutex_;
  bool sync_on_write_{true};

  using magic_type = std::uint32_t;
  using formate_ver_type = std::uint32_t;
  magic_type kMetaMagic = 0x4746534D;
  formate_ver_type kMetaFormatVersion = 1;

  // for Append / RotateToNextSeq / OpenActiveSegment)
  static constexpr int kAppendFlags = O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC;
  // (for ReplaySegment)
  static constexpr int kReplayFlags = O_RDWR | O_CLOEXEC;
  // (for LoadCheckpoint)
  static constexpr int kReadOnlyFlags = O_RDONLY | O_CLOEXEC;

  auto OpenSegment(std::uint64_t seq, int flags)
      -> std::expected<FdPtr, StorageError>;

  auto WriteAll(int fd, const void *data, std::size_t size)
      -> std::expected<void, StorageError>;

  auto ReadExact(int fd, std::size_t size)
      -> std::expected<std::string, StorageError>;

  auto PreadExact(int fd, std::size_t size, off_t offset)
      -> std::expected<std::string, StorageError>;

public:
  MasterOpLog(std::filesystem::path state_dir) : state_dir_(state_dir) {
    std::filesystem::create_directories(state_dir_);
    checkpoint_path_ = state_dir_ / "checkpoint.bin";
  }

  auto SetCurrentSeq(std::uint64_t seq) -> void {
    std::lock_guard<std::mutex> lk{oplog_mutex_};
    fd_.reset();
    current_seq_ = seq;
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

  auto LoadCheckpoint()
      -> std::expected<std::optional<gfs_master::MasterCheckpoint>,
                       StorageError>;

  auto ListLogSequences() const
      -> std::expected<std::vector<std::uint64_t>, StorageError>;

  auto DeleteSegmentsUpTo(std::uint64_t max_seq)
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
  if (sync_on_write_ && ::fsync(fd) < 0) {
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

inline auto MasterOpLog::OpenSegment(std::uint64_t seq, int flags)
    -> std::expected<FdPtr, StorageError> {

  // open the file
  int new_fd = ::open(GetOpLogPath(seq).c_str(), flags, 0644);

  if (new_fd < 0) {
    return std::unexpected(StorageError::IoError);
  }
  FdPtr fd_ptr{new int(new_fd), closer};
  // posix data structure that holds
  // size, permissions, timestamps, and identity on disk.
  struct stat st;
  if (::fstat(new_fd, &st) < 0) {
    return std::unexpected(StorageError::IoError);
  }

  if (flags & O_CREAT) {
    // create flags is there , need to meta data if needed
    if (st.st_size == 0) {
      std::string frame;
      frame.reserve(sizeof(magic_type) + sizeof(formate_ver_type));
      auto m = to_little_endian_32(kMetaMagic);
      auto f = to_little_endian_32(kMetaFormatVersion);
      frame.append(reinterpret_cast<char *>(&m), sizeof(magic_type));
      frame.append(reinterpret_cast<char *>(&f), sizeof(formate_ver_type));

      auto res = WriteAll(new_fd, reinterpret_cast<void *>(frame.data()),
                          frame.size());
      if (!res) {
        return std::unexpected(StorageError::IoError);
      }
    } else if (st.st_size > 0 && st.st_size < 8) {
      return std::unexpected(StorageError::MetaCorrupted);
    }
  }

  if (!(flags & O_CREAT) && (st.st_size < 8)) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  auto hdr_res =
      PreadExact(new_fd, sizeof(magic_type) + sizeof(formate_ver_type), 0);
  if (!hdr_res) {
    return std::unexpected(hdr_res.error());
  }
  if (hdr_res->size() < sizeof(magic_type) + sizeof(formate_ver_type)) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  magic_type magic_le = 0;
  formate_ver_type ver_le = 0;
  std::memcpy(&magic_le, hdr_res->data(), sizeof(magic_le));
  std::memcpy(&ver_le, hdr_res->data() + sizeof(magic_le), sizeof(ver_le));

  if (from_little_endian_32(magic_le) != kMetaMagic ||
      from_little_endian_32(ver_le) != kMetaFormatVersion) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  return fd_ptr;
}

inline auto MasterOpLog::Append(const gfs_master::OpLogEntry &op_log)
    -> std::expected<void, StorageError> {
  if (op_log.op_case() == gfs_master::OpLogEntry::OP_NOT_SET) {
    return std::unexpected(StorageError::InvalidArgument);
  }
  std::string payload{};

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

  if (fd_ == nullptr) {
    auto res = OpenSegment(current_seq_, kAppendFlags);
    if (!res) {
      return std::unexpected(res.error());
    }

    fd_ = std::move(*res);
  }

  if (auto res = WriteAll(*fd_, frame.data(), frame.size()); !res) {
    return std::unexpected(res.error());
  }

  return {};
}

inline auto MasterOpLog::RotateToNextSeq()
    -> std::expected<uint64_t, StorageError> {
  std::unique_lock<std::mutex> lk{oplog_mutex_};
  const std::uint64_t covered_seq_ = current_seq_;
  if (fd_ != nullptr && *fd_ >= 0 && sync_on_write_) {
    ::fsync(*fd_);
  }

  auto res = OpenSegment(current_seq_ + 1, kAppendFlags);
  if (!res) {
    return std::unexpected(res.error());
  }

  fd_ = std::move(res.value());
  current_seq_ += 1;

  return covered_seq_;
}

inline auto MasterOpLog::ReplaySegment(std::uint64_t seq,
                                       const ReplayCallback &on_entry)
    -> std::expected<void, StorageError> {
  std::unique_lock<std::mutex> lk{oplog_mutex_};
  auto res = OpenSegment(seq, kReplayFlags);

  if (!res) {
    return std::unexpected(res.error());
  }

  auto fd = std::move(*res);
  std::size_t valid_end_offset = sizeof(magic_type) + sizeof(formate_ver_type);
  std::size_t header_size = 2 * sizeof(std::uint32_t); // len + crc

  bool is_truncated{false};

  while (true) {
    auto header_res = PreadExact(*fd, header_size, valid_end_offset);
    if (!header_res) {
      return std::unexpected(header_res.error());
    }
    if (header_res.value().size() == 0) {
      break; // EOF
    }
    if (header_res.value().size() != header_size) {
      is_truncated = true;
      break;
    }

    std::uint32_t len{};
    std::uint32_t crc{};
    std::memcpy(&len, header_res.value().data(), sizeof(std::uint32_t));
    std::memcpy(&crc, header_res.value().data() + sizeof(std::uint32_t),
                sizeof(std::uint32_t));

    len = from_little_endian_32(len);

    if (len == 0 || len > 16 * gfs::mb_1) {
      is_truncated = true;
      break;
    }

    crc = from_little_endian_32(crc);

    auto payload_res = PreadExact(*fd, len, valid_end_offset + header_size);
    if (!payload_res) {
      return std::unexpected(payload_res.error());
    }

    absl::crc32c_t computed_crc = absl::ComputeCrc32c(payload_res.value());
    if (static_cast<std::uint32_t>(computed_crc) != crc ||
        len != payload_res.value().size()) {
      is_truncated = true;
      break;
    }

    gfs_master::OpLogEntry op_log_entry;
    bool status = op_log_entry.ParseFromArray(payload_res.value().data(),
                                              payload_res.value().size());

    if (!status) {
      is_truncated = true;
      break;
    }
    if (auto cb_res = on_entry(op_log_entry); !cb_res) {
      return cb_res;
    }

    valid_end_offset += (payload_res->size() + header_size);
  }

  if (is_truncated) {
    if (::ftruncate(*fd, static_cast<off_t>(valid_end_offset)) != 0) {
      return std::unexpected(StorageError::IoError);
    }
    if (sync_on_write_) {
      ::fsync(*fd);
    }
    return {};
  }

  return {};
}

inline auto
MasterOpLog::SaveCheckpoint(const gfs_master::MasterCheckpoint &check_point)
    -> std::expected<void, StorageError> {
  std::string payload{};

  if (!check_point.SerializeToString(&payload)) {
    return std::unexpected(StorageError::InvalidArgument);
  }

  gfs::AtomicFile file{checkpoint_path_};
  auto &writer = file.stream();

  std::string frame;
  frame.reserve(sizeof(magic_type) + sizeof(formate_ver_type) +
                sizeof(std::uint32_t) + payload.size());
  auto m = to_little_endian_32(kMetaMagic);
  auto f = to_little_endian_32(kMetaFormatVersion);
  uint32_t crc =
      to_little_endian_32(static_cast<uint32_t>(absl::ComputeCrc32c(payload)));
  frame.append(reinterpret_cast<char *>(&m), sizeof(magic_type));
  frame.append(reinterpret_cast<char *>(&f), sizeof(formate_ver_type));
  frame.append(reinterpret_cast<char *>(&crc), sizeof(std::uint32_t));
  frame.append(payload.data(), payload.size());

  writer.write(frame.data(), frame.size());

  if (!writer.good())
    return std::unexpected(StorageError::IoError);

  if (auto res = file.commit(); !res) {
    return std::unexpected(res.error());
  }

  if (sync_on_write_) {
    int dir_fd = ::open(state_dir_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir_fd < 0) {
      return std::unexpected(StorageError::IoError);
    }
    if (::fsync(dir_fd) != 0) {
      ::close(dir_fd);
      return std::unexpected(StorageError::IoError);
    }
    ::close(dir_fd);
  }

  return {};
}

inline auto MasterOpLog::LoadCheckpoint()
    -> std::expected<std::optional<gfs_master::MasterCheckpoint>,
                     StorageError> {
  // clean up any leftover .tmp_stage_* files from an interrupted AtomicFile.
  std::error_code ec;
  if (std::filesystem::exists(state_dir_, ec)) {
    for (const auto &entry :
         std::filesystem::directory_iterator(state_dir_, ec)) {
      if (ec) {
        return std::unexpected(StorageError::IoError);
      }
      if (entry.is_regular_file(ec) &&
          entry.path().filename().string().starts_with(".tmp_stage_")) {
        std::filesystem::remove(entry.path(), ec);
      }
    }
  }

  if (!std::filesystem::exists(checkpoint_path_, ec)) {
    if (ec) {
      return std::unexpected(StorageError::IoError);
    }
    return std::nullopt;
  }

  int raw_fd = ::open(checkpoint_path_.c_str(), kReadOnlyFlags);
  if (raw_fd < 0) {
    return std::unexpected(StorageError::InvalidArgument);
  }
  FdPtr fd{new int(raw_fd), closer};

  struct stat st{};
  if (::fstat(*fd, &st) != 0) {
    return std::unexpected(StorageError::IoError);
  }

  constexpr std::size_t kHeaderSize =
      sizeof(magic_type) + sizeof(formate_ver_type) + sizeof(std::uint32_t);
  if (st.st_size < static_cast<off_t>(kHeaderSize)) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  // read and verify header
  auto header_res = ReadExact(*fd, kHeaderSize);
  if (!header_res) {
    return std::unexpected(header_res.error());
  }
  if (header_res->size() != kHeaderSize) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  magic_type magic{};
  formate_ver_type format_ver{};
  std::uint32_t expected_crc{};
  std::memcpy(&magic, header_res->data(), sizeof(magic_type));
  std::memcpy(&format_ver, header_res->data() + sizeof(magic_type),
              sizeof(formate_ver_type));
  std::memcpy(&expected_crc,
              header_res->data() + sizeof(magic_type) +
                  sizeof(formate_ver_type),
              sizeof(std::uint32_t));

  magic = from_little_endian_32(magic);
  format_ver = from_little_endian_32(format_ver);
  expected_crc = from_little_endian_32(expected_crc);

  if (magic != kMetaMagic || format_ver != kMetaFormatVersion) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  // payload verification
  const std::size_t payload_size =
      static_cast<std::size_t>(st.st_size) - kHeaderSize;
  auto payload_res = ReadExact(*fd, payload_size);
  if (!payload_res) {
    return std::unexpected(payload_res.error());
  }
  if (payload_res->size() != payload_size) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  const auto computed_crc =
      static_cast<std::uint32_t>(absl::ComputeCrc32c(*payload_res));
  if (computed_crc != expected_crc) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  gfs_master::MasterCheckpoint ckpt;
  if (!ckpt.ParseFromArray(payload_res->data(),
                           static_cast<int>(payload_res->size()))) {
    return std::unexpected(StorageError::MetaCorrupted);
  }

  return ckpt;
}

inline auto MasterOpLog::ListLogSequences() const
    -> std::expected<std::vector<std::uint64_t>, StorageError> {
  std::vector<std::uint64_t> seqs;
  std::error_code ec;

  if (!std::filesystem::exists(state_dir_, ec)) {
    if (ec) {
      return std::unexpected(StorageError::IoError);
    }
    return seqs;
  }

  constexpr std::string_view kPrefix = "oplog_";
  constexpr std::string_view kSuffix = ".bin";

  for (const auto &entry :
       std::filesystem::directory_iterator(state_dir_, ec)) {
    if (ec) {
      return std::unexpected(StorageError::IoError);
    }
    if (!entry.is_regular_file(ec)) {
      continue;
    }

    const std::string name = entry.path().filename().string();
    if (name.size() <= kPrefix.size() + kSuffix.size() ||
        !name.starts_with(kPrefix) || !name.ends_with(kSuffix)) {
      continue;
    }

    const std::string_view digits{name.data() + kPrefix.size(),
                                  name.size() - kPrefix.size() -
                                      kSuffix.size()};

    std::uint64_t seq{};
    auto [ptr, parse_ec] =
        std::from_chars(digits.data(), digits.data() + digits.size(), seq);
    if (parse_ec == std::errc{} && ptr == digits.data() + digits.size()) {
      seqs.push_back(seq);
    }
  }

  std::sort(seqs.begin(), seqs.end());
  return seqs;
}

inline auto MasterOpLog::DeleteSegmentsUpTo(std::uint64_t max_seq)
    -> std::expected<void, StorageError> {
  std::unique_lock<std::mutex> lk{oplog_mutex_};
  auto seqs_res = ListLogSequences();
  if (!seqs_res) {
    return std::unexpected(seqs_res.error());
  }

  std::error_code ec;
  for (std::uint64_t seq : *seqs_res) {
    if (seq > max_seq) {
      break; // sorted ascending
    }
    std::filesystem::remove(GetOpLogPath(seq), ec);
    if (ec) {
      return std::unexpected(StorageError::IoError);
    }
  }

  return {};
}
} // namespace gfs