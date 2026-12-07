#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace packet {

    struct Packet {
        
        std::uint32_t flow_id{0};
        std::uint64_t timestamp_ns{0};
        std::vector<std::uint8_t> payload;

        [[nodiscard]] std::size_t payload_size() const noexcept
        {
            return payload.size();
        }
    };
    
} //namespace packet
