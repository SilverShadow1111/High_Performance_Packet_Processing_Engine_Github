#include "packet/serialization.hpp"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <vector>

#include <gtest/gtest.h>

TEST(SerializationTest, RoundTripPreservesAllFields)
{
    packet::Packet original;
    original.flow_id = 42;
    original.timestamp_ns = 123456789;
    original.payload = {1, 2, 3, 4};

    const std::vector<std::uint8_t> bytes = packet::serialize(original);
    const std::optional<packet::Packet> decoded = packet::deserialize(bytes);

    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->flow_id, original.flow_id);
    EXPECT_EQ(decoded->timestamp_ns, original.timestamp_ns);
    EXPECT_EQ(decoded->payload, original.payload);
}

TEST(SerializationTest, ProducesExpectedBigEndianBytes)
{
    packet::Packet input;
    input.flow_id = 1;
    input.timestamp_ns = 1000;
    input.payload = {0xAA, 0xBB};

    const std::vector<std::uint8_t> expected{
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xE8,
        0xAA, 0xBB,
    };

    EXPECT_EQ(packet::serialize(input), expected);
}

TEST(SerializationTest, EmptyPayloadRoundTrip)
{
    packet::Packet original;
    original.flow_id = 7;
    original.timestamp_ns = 99;

    const std::vector<std::uint8_t> bytes = packet::serialize(original);
    const std::optional<packet::Packet> decoded = packet::deserialize(bytes);

    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(bytes.size(), std::size_t{12});
    EXPECT_EQ(decoded->flow_id, original.flow_id);
    EXPECT_EQ(decoded->timestamp_ns, original.timestamp_ns);
    EXPECT_TRUE(decoded->payload.empty());
}

TEST(SerializationTest, RejectsEveryTruncatedHeader)
{
    for (std::size_t length = 0; length < 12; ++length) {
        SCOPED_TRACE(length);
        const std::vector<std::uint8_t> bytes(length, 0);

        EXPECT_FALSE(packet::deserialize(bytes).has_value());
    }
}

TEST(SerializationTest, AcceptsHeaderWithoutPayload)
{
    const std::vector<std::uint8_t> bytes(12, 0);

    const std::optional<packet::Packet> decoded = packet::deserialize(bytes);

    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->flow_id, std::uint32_t{0});
    EXPECT_EQ(decoded->timestamp_ns, std::uint64_t{0});
    EXPECT_TRUE(decoded->payload.empty());
}

TEST(SerializationTest, PreservesArbitraryBinaryPayload)
{
    packet::Packet original;
    original.flow_id = 10;
    original.timestamp_ns = 20;
    original.payload = {0x00, 0xFF, 0x7F, 0x80, 0x00};

    const std::vector<std::uint8_t> bytes = packet::serialize(original);
    const std::optional<packet::Packet> decoded = packet::deserialize(bytes);

    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->payload, original.payload);
}

TEST(SerializationTest, PreservesMaximumIntegerValues)
{
    packet::Packet original;
    original.flow_id = std::numeric_limits<std::uint32_t>::max();
    original.timestamp_ns = std::numeric_limits<std::uint64_t>::max();

    const std::vector<std::uint8_t> bytes = packet::serialize(original);
    ASSERT_EQ(bytes.size(), std::size_t{12});

    for (const std::uint8_t byte : bytes) {
        EXPECT_EQ(byte, std::uint8_t{0xFF});
    }

    const std::optional<packet::Packet> decoded = packet::deserialize(bytes);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->flow_id, original.flow_id);
    EXPECT_EQ(decoded->timestamp_ns, original.timestamp_ns);
}

TEST(SerializationIntoTest, DeserializesHeaderAndPayload)
{
    packet::Packet original;
    original.flow_id = 123;
    original.timestamp_ns = 987654321;
    original.payload = {0x00, 0x7F, 0x80, 0xFF};
    const std::vector<std::uint8_t> bytes = packet::serialize(original);
    packet::Packet output;

    ASSERT_TRUE(packet::deserialize_into(bytes, output));
    EXPECT_EQ(output.flow_id, original.flow_id);
    EXPECT_EQ(output.timestamp_ns, original.timestamp_ns);
    EXPECT_EQ(output.payload, original.payload);
}

TEST(SerializationIntoTest, RepeatedlyDeserializesIntoSamePacket)
{
    packet::Packet first;
    first.flow_id = 1;
    first.timestamp_ns = 10;
    first.payload = {1, 2, 3, 4};

    packet::Packet second;
    second.flow_id = 2;
    second.timestamp_ns = 20;
    second.payload = {9, 8, 7};

    const std::vector<std::uint8_t> first_bytes = packet::serialize(first);
    const std::vector<std::uint8_t> second_bytes = packet::serialize(second);
    packet::Packet output;
    ASSERT_TRUE(packet::deserialize_into(first_bytes, output));
    EXPECT_EQ(output.flow_id, first.flow_id);
    EXPECT_EQ(output.timestamp_ns, first.timestamp_ns);
    EXPECT_EQ(output.payload, first.payload);

    ASSERT_TRUE(packet::deserialize_into(second_bytes, output));
    EXPECT_EQ(output.flow_id, second.flow_id);
    EXPECT_EQ(output.timestamp_ns, second.timestamp_ns);
    EXPECT_EQ(output.payload, second.payload);
}

TEST(SerializationIntoTest, ReusesReservedPayloadStorageWhenPayloadFits)
{
    packet::Packet input;
    input.flow_id = 3;
    input.timestamp_ns = 30;
    input.payload = {1, 2, 3, 4, 5, 6, 7, 8};
    const std::vector<std::uint8_t> bytes = packet::serialize(input);

    packet::Packet output;
    output.payload.reserve(64);
    output.payload.assign(16, 0xEE);
    const std::size_t original_capacity = output.payload.capacity();
    const std::uint8_t* const original_storage = output.payload.data();

    ASSERT_TRUE(packet::deserialize_into(bytes, output));
    EXPECT_EQ(output.payload, input.payload);
    EXPECT_EQ(output.payload.capacity(), original_capacity);
    EXPECT_EQ(output.payload.data(), original_storage);
}

TEST(SerializationIntoTest, ReplacesLargerPayloadWithSmallerPayload)
{
    packet::Packet input;
    input.flow_id = 4;
    input.timestamp_ns = 40;
    input.payload = {0xAA, 0xBB};
    const std::vector<std::uint8_t> bytes = packet::serialize(input);

    packet::Packet output;
    output.payload.assign(128, 0xCC);
    const std::size_t original_capacity = output.payload.capacity();

    ASSERT_TRUE(packet::deserialize_into(bytes, output));
    EXPECT_EQ(output.payload, input.payload);
    EXPECT_EQ(output.payload.capacity(), original_capacity);
}

TEST(SerializationIntoTest, GrowsPayloadStorageWhenCapacityIsInsufficient)
{
    packet::Packet output;
    output.payload.reserve(8);
    const std::size_t original_capacity = output.payload.capacity();
    ASSERT_LT(original_capacity, output.payload.max_size());

    packet::Packet input;
    input.flow_id = 5;
    input.timestamp_ns = 50;
    input.payload.assign(original_capacity + 1, 0x5A);
    const std::vector<std::uint8_t> bytes = packet::serialize(input);

    ASSERT_TRUE(packet::deserialize_into(bytes, output));
    EXPECT_EQ(output.payload, input.payload);
    EXPECT_GE(output.payload.capacity(), input.payload.size());
}

TEST(SerializationIntoTest, HandlesEmptyPayloadAndRetainsCapacity)
{
    packet::Packet input;
    input.flow_id = 6;
    input.timestamp_ns = 60;
    const std::vector<std::uint8_t> bytes = packet::serialize(input);

    packet::Packet output;
    output.payload.assign(32, 0xDD);
    const std::size_t original_capacity = output.payload.capacity();

    ASSERT_TRUE(packet::deserialize_into(bytes, output));
    EXPECT_EQ(output.flow_id, input.flow_id);
    EXPECT_EQ(output.timestamp_ns, input.timestamp_ns);
    EXPECT_TRUE(output.payload.empty());
    EXPECT_EQ(output.payload.capacity(), original_capacity);
}

TEST(SerializationIntoTest, ShortInputLeavesOutputUnchanged)
{
    packet::Packet output;
    output.flow_id = 77;
    output.timestamp_ns = 88;
    output.payload = {0x00, 0xFF, 0x10};
    const packet::Packet expected = output;
    const std::size_t original_capacity = output.payload.capacity();
    const std::uint8_t* const original_storage = output.payload.data();

    for (std::size_t length = 0; length < 12; ++length) {
        SCOPED_TRACE(length);
        const std::vector<std::uint8_t> bytes(length, 0xAB);

        EXPECT_FALSE(packet::deserialize_into(bytes, output));
        EXPECT_EQ(output.flow_id, expected.flow_id);
        EXPECT_EQ(output.timestamp_ns, expected.timestamp_ns);
        EXPECT_EQ(output.payload, expected.payload);
        EXPECT_EQ(output.payload.capacity(), original_capacity);
        EXPECT_EQ(output.payload.data(), original_storage);
    }
}

TEST(SerializationIntoTest, MatchesExistingDeserializeApi)
{
    packet::Packet input;
    input.flow_id = std::numeric_limits<std::uint32_t>::max();
    input.timestamp_ns = std::numeric_limits<std::uint64_t>::max();
    input.payload = {0x00, 0x01, 0xFE, 0xFF};
    const std::vector<std::uint8_t> bytes = packet::serialize(input);

    const std::optional<packet::Packet> existing = packet::deserialize(bytes);
    packet::Packet reusable_output;
    const bool reusable_succeeded =
        packet::deserialize_into(bytes, reusable_output);

    ASSERT_TRUE(existing.has_value());
    ASSERT_TRUE(reusable_succeeded);
    EXPECT_EQ(reusable_output.flow_id, existing->flow_id);
    EXPECT_EQ(reusable_output.timestamp_ns, existing->timestamp_ns);
    EXPECT_EQ(reusable_output.payload, existing->payload);
}
