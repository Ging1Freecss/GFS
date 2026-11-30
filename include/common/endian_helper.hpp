#pragma once

#include <bit>
#include <cstdint>

namespace gfs {
constexpr auto to_little_endian_32(std::uint32_t val) noexcept
    -> std::uint32_t {
  if constexpr (std::endian::native == std::endian::little) {
    return val;
  } else {
    return std::byteswap(val);
  }
}

constexpr auto from_little_endian_32(std::uint32_t val) noexcept
    -> std::uint32_t {
  return to_little_endian_32(val);
}

constexpr auto to_little_endian_64(std::uint64_t val) noexcept
    -> std::uint64_t {
  if constexpr (std::endian::native == std::endian::little) {
    return val;
  } else {
    return std::byteswap(val);
  }
}

constexpr auto from_little_endian_64(std::uint64_t val) noexcept
    -> std::uint64_t {
  return to_little_endian_64(val);
}
} // namespace gfs