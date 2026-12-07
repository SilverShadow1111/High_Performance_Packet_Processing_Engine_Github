#include "packet/serialization.hpp"

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace packet {
namespace {

constexpr std::size_t kFlowIdOffset = 0;
constexpr std::size_t kTimestampOffset = 4;
constexpr std::size_t kHeaderSize = 12;

void write_uint32_big_endian(
    std::vector<std::uint8_t>& bytes,
    std::size_t offset,
    std::uint32_t value)
{
    bytes[offset] = static_cast<std::uint8_t>((value >> 24U) & 0xFFU);
    bytes[offset + 1] = static_cast<std::uint8_t>((value >> 16U) & 0xFFU);
    bytes[offset + 2] = static_cast<std::uint8_t>((value >> 8U) & 0xFFU);
    bytes[offset + 3] = static_cast<std::uint8_t>(value & 0xFFU);
}

void write_uint64_big_endian(
    std::vector<std::uint8_t>& bytes,
    std::size_t offset,
    std::uint64_t value)
{
    bytes[offset] = static_cast<std::uint8_t>((value >> 56U) & 0xFFU);
    bytes[offset + 1] = static_cast<std::uint8_t>((value >> 48U) & 0xFFU);
    bytes[offset + 2] = static_cast<std::uint8_t>((value >> 40U) & 0xFFU);
    bytes[offset + 3] = static_cast<std::uint8_t>((value >> 32U) & 0xFFU);
    bytes[offset + 4] = static_cast<std::uint8_t>((value >> 24U) & 0xFFU);
    bytes[offset + 5] = static_cast<std::uint8_t>((value >> 16U) & 0xFFU);
    bytes[offset + 6] = static_cast<std::uint8_t>((value >> 8U) & 0xFFU);
    bytes[offset + 7] = static_cast<std::uint8_t>(value & 0xFFU);
}

[[nodiscard]] std::uint32_t read_uint32_big_endian(
    std::span<const std::uint8_t> bytes,
    std::size_t offset)
{
    return (static_cast<std::uint32_t>(bytes[offset]) << 24U)
        | (static_cast<std::uint32_t>(bytes[offset + 1]) << 16U)
        | (static_cast<std::uint32_t>(bytes[offset + 2]) << 8U)
        | static_cast<std::uint32_t>(bytes[offset + 3]);
}

[[nodiscard]] std::uint64_t read_uint64_big_endian(
    std::span<const std::uint8_t> bytes,
    std::size_t offset)
{
    return (static_cast<std::uint64_t>(bytes[offset]) << 56U)
        | (static_cast<std::uint64_t>(bytes[offset + 1]) << 48U)
        | (static_cast<std::uint64_t>(bytes[offset + 2]) << 40U)
        | (static_cast<std::uint64_t>(bytes[offset + 3]) << 32U)
        | (static_cast<std::uint64_t>(bytes[offset + 4]) << 24U)
        | (static_cast<std::uint64_t>(bytes[offset + 5]) << 16U)
        | (static_cast<std::uint64_t>(bytes[offset + 6]) << 8U)
        | static_cast<std::uint64_t>(bytes[offset + 7]);
}

} // namespace

std::vector<std::uint8_t> serialize(const Packet& packet)
{
    std::vector<std::uint8_t> bytes(kHeaderSize);

    write_uint32_big_endian(bytes, kFlowIdOffset, packet.flow_id);
    write_uint64_big_endian(bytes, kTimestampOffset, packet.timestamp_ns);
    bytes.insert(bytes.end(), packet.payload.begin(), packet.payload.end());

    return bytes;
}

std::optional<Packet> deserialize(std::span<const std::uint8_t> bytes)
{
    if (bytes.size() < kHeaderSize) {
        return std::nullopt;
    }

    Packet packet;
    packet.flow_id = read_uint32_big_endian(bytes, kFlowIdOffset);
    packet.timestamp_ns = read_uint64_big_endian(bytes, kTimestampOffset);

    const std::span<const std::uint8_t> payload = bytes.subspan(kHeaderSize);
    packet.payload.assign(payload.begin(), payload.end());

    return packet;
}

bool deserialize_into(
    std::span<const std::uint8_t> bytes,
    Packet& output)
{
    if (bytes.size() < kHeaderSize) {
        return false;
    }

    const std::uint32_t flow_id =
        read_uint32_big_endian(bytes, kFlowIdOffset);
    const std::uint64_t timestamp_ns =
        read_uint64_big_endian(bytes, kTimestampOffset);
    const std::span<const std::uint8_t> payload =
        bytes.subspan(kHeaderSize);

    output.payload.assign(payload.begin(), payload.end());
    output.flow_id = flow_id;
    output.timestamp_ns = timestamp_ns;
    return true;
}

} // namespace packet
