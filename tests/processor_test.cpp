#include "packet/processor.hpp"

#include <cstdint>

#include <gtest/gtest.h>

TEST(PacketProcessorTest, InitialStatisticsAreZero)
{
    const packet::PacketProcessor processor;

    EXPECT_EQ(processor.stats().processed_packets, std::uint64_t{0});
    EXPECT_EQ(processor.stats().processed_payload_bytes, std::uint64_t{0});
}

TEST(PacketProcessorTest, ProcessingOnePacketUpdatesStatistics)
{
    packet::Packet input;
    input.payload = {1, 2, 3};
    packet::PacketProcessor processor;

    processor.process(input);

    EXPECT_EQ(processor.stats().processed_packets, std::uint64_t{1});
    EXPECT_EQ(processor.stats().processed_payload_bytes, std::uint64_t{3});
}

TEST(PacketProcessorTest, ProcessingMultiplePacketsAccumulatesStatistics)
{
    packet::Packet first;
    first.payload = {1, 2};

    packet::Packet second;
    second.payload = {3, 4, 5, 6};

    packet::Packet third;
    third.payload = {7};

    packet::PacketProcessor processor;
    processor.process(first);
    processor.process(second);
    processor.process(third);

    EXPECT_EQ(processor.stats().processed_packets, std::uint64_t{3});
    EXPECT_EQ(processor.stats().processed_payload_bytes, std::uint64_t{7});
}

TEST(PacketProcessorTest, EmptyPayloadAddsNoPayloadBytes)
{
    packet::Packet non_empty;
    non_empty.payload = {1, 2};
    const packet::Packet empty;

    packet::PacketProcessor processor;
    processor.process(non_empty);
    processor.process(empty);

    EXPECT_EQ(processor.stats().processed_packets, std::uint64_t{2});
    EXPECT_EQ(processor.stats().processed_payload_bytes, std::uint64_t{2});
}

TEST(PacketProcessorTest, ProcessingDoesNotModifyInputPacket)
{
    packet::Packet input;
    input.flow_id = 42;
    input.timestamp_ns = 123456789;
    input.payload = {0x00, 0x7F, 0xFF};
    const packet::Packet original = input;

    packet::PacketProcessor processor;
    processor.process(input);

    EXPECT_EQ(input.flow_id, original.flow_id);
    EXPECT_EQ(input.timestamp_ns, original.timestamp_ns);
    EXPECT_EQ(input.payload, original.payload);
}
