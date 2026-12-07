#pragma once

#include "packet/packet.hpp"

#include <cstdint>

namespace packet {

struct ProcessingStats {
    std::uint64_t processed_packets{0};
    std::uint64_t processed_payload_bytes{0};
};

class PacketProcessor {
public:
    void process(const Packet& packet);

    [[nodiscard]] const ProcessingStats& stats() const noexcept;

private:
    ProcessingStats stats_;
};

} // namespace packet
