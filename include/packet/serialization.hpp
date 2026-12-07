#pragma once

#include "packet/packet.hpp"

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

namespace packet {

[[nodiscard]] std::vector<std::uint8_t> serialize(const Packet& packet);

[[nodiscard]] std::optional<Packet> deserialize(
    std::span<const std::uint8_t> bytes);

// Deserializes into caller-owned storage so output.payload can reuse its
// existing capacity. The input span must not overlap output.payload storage.
// Inputs shorter than the wire header return false without modifying output.
// Allocation exceptions from payload assignment propagate normally; header
// fields are updated only after payload assignment succeeds.
[[nodiscard]] bool deserialize_into(
    std::span<const std::uint8_t> bytes,
    Packet& output);

} // namespace packet
