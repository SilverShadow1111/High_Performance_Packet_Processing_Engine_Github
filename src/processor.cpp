#include "packet/processor.hpp"

#include <cstdint>

namespace packet {

void PacketProcessor::process(const Packet& packet)
{
    ++stats_.processed_packets;
    stats_.processed_payload_bytes +=
        static_cast<std::uint64_t>(packet.payload_size());
}

const ProcessingStats& PacketProcessor::stats() const noexcept
{
    return stats_;
}

} // namespace packet
