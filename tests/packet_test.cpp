#include "packet/packet.hpp"

#include <cstddef>
#include <cstdint>
#include <vector>

#include <gtest/gtest.h>

TEST(PacketTest, DefaultConstruction)
{
    const packet::Packet packet;

    EXPECT_EQ(packet.flow_id, 0U);
    EXPECT_EQ(packet.timestamp_ns, std::uint64_t{0});
    EXPECT_TRUE(packet.payload.empty());
}

TEST(PacketTest, StoresPayloadContents)
{
    packet::Packet packet;
    packet.payload = {0x01, 0x7F, 0xFF};

    const std::vector<std::uint8_t> expected{0x01, 0x7F, 0xFF};
    EXPECT_EQ(packet.payload, expected);
}

TEST(PacketTest, ReportsPayloadSize)
{
    packet::Packet packet;
    packet.payload = {10, 20, 30, 40};

    EXPECT_EQ(packet.payload_size(), std::size_t{4});
}

TEST(PacketTest, EmptyPayloadSize)
{
    const packet::Packet pkt;

    EXPECT_EQ(pkt.payload_size(), std::size_t{0});
}

TEST(PacketTest, PayloadSizeAfterModification)
{
    packet::Packet pkt;

    pkt.payload = {1, 2, 3};
    EXPECT_EQ(pkt.payload_size(), std::size_t{3});

    pkt.payload.push_back(4);
    EXPECT_EQ(pkt.payload_size(), std::size_t{4});

    pkt.payload.clear();
    EXPECT_EQ(pkt.payload_size(), std::size_t{0});
}
