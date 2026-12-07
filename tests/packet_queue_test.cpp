#include "packet/packet_queue.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <optional>
#include <span>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace {

using namespace std::chrono_literals;

constexpr auto kObservationTimeout = 100ms;
constexpr auto kCompletionTimeout = 2s;

// A not-ready result is an external observation that an operation has not
// completed. It does not prove the worker's exact internal instruction or that
// it has already entered condition_variable::wait().

packet::Packet make_packet(
    std::uint32_t flow_id,
    std::vector<std::uint8_t> payload = {})
{
    packet::Packet packet;
    packet.flow_id = flow_id;
    packet.timestamp_ns = static_cast<std::uint64_t>(flow_id) * 100;
    packet.payload = std::move(payload);
    return packet;
}

bool all_futures_ready(
    std::vector<std::future<void>>& futures,
    std::chrono::steady_clock::duration timeout)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (std::future<void>& future : futures) {
        if (future.wait_until(deadline) != std::future_status::ready) {
            return false;
        }
    }
    return true;
}

void expect_same_flow_ids(
    std::vector<std::uint32_t> actual,
    std::vector<std::uint32_t> expected)
{
    std::sort(actual.begin(), actual.end());
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(actual, expected);
}

} // namespace

TEST(PacketQueueTest, RejectsZeroCapacity)
{
    EXPECT_THROW(packet::PacketQueue{0}, std::invalid_argument);
}

TEST(PacketQueueTest, StartsEmptyWithConfiguredCapacity)
{
    const packet::PacketQueue queue{3};

    EXPECT_EQ(queue.capacity(), std::size_t{3});
    EXPECT_EQ(queue.size(), std::size_t{0});
    EXPECT_TRUE(queue.empty());
    EXPECT_FALSE(queue.is_closed());
}

TEST(PacketQueueTest, PushAndPopPreservePacketFields)
{
    packet::PacketQueue queue{2};
    packet::Packet input = make_packet(42, {0x00, 0x7F, 0xFF});

    EXPECT_TRUE(queue.push(input));
    const std::optional<packet::Packet> output = queue.pop();

    ASSERT_TRUE(output.has_value());
    EXPECT_EQ(output->flow_id, input.flow_id);
    EXPECT_EQ(output->timestamp_ns, input.timestamp_ns);
    EXPECT_EQ(output->payload, input.payload);
}

TEST(PacketQueueTest, PreservesFifoOrdering)
{
    packet::PacketQueue queue{3};

    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));
    EXPECT_TRUE(queue.push(make_packet(3)));

    for (std::uint32_t expected_flow_id = 1;
         expected_flow_id <= 3;
         ++expected_flow_id) {
        const std::optional<packet::Packet> output = queue.pop();
        ASSERT_TRUE(output.has_value());
        EXPECT_EQ(output->flow_id, expected_flow_id);
    }
}

TEST(PacketQueueTest, SizeChangesAfterPushAndPop)
{
    packet::PacketQueue queue{2};

    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_EQ(queue.size(), std::size_t{1});
    EXPECT_FALSE(queue.empty());

    EXPECT_TRUE(queue.push(make_packet(2)));
    EXPECT_EQ(queue.size(), std::size_t{2});

    EXPECT_TRUE(queue.pop().has_value());
    EXPECT_EQ(queue.size(), std::size_t{1});

    EXPECT_TRUE(queue.pop().has_value());
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueTest, SupportsCopyAndMoveInsertion)
{
    packet::PacketQueue queue{2};
    packet::Packet copied = make_packet(10, {1, 2});
    packet::Packet moved = make_packet(20, {3, 4, 5});
    const std::vector<std::uint8_t> moved_payload = moved.payload;

    EXPECT_TRUE(queue.push(copied));
    EXPECT_EQ(copied.payload, (std::vector<std::uint8_t>{1, 2}));
    EXPECT_TRUE(queue.push(std::move(moved)));

    const std::optional<packet::Packet> first = queue.pop();
    const std::optional<packet::Packet> second = queue.pop();

    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(first->flow_id, std::uint32_t{10});
    EXPECT_EQ(second->flow_id, std::uint32_t{20});
    EXPECT_EQ(second->payload, moved_payload);
}

TEST(PacketQueueTest, ClosingEmptyQueueMakesPopReturnNullopt)
{
    packet::PacketQueue queue{1};

    queue.close();

    EXPECT_TRUE(queue.is_closed());
    EXPECT_TRUE(queue.empty());
    EXPECT_FALSE(queue.pop().has_value());
}

TEST(PacketQueueTest, RejectsPushAfterClose)
{
    packet::PacketQueue queue{1};
    queue.close();

    EXPECT_FALSE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueTest, DrainsQueuedPacketsAfterClose)
{
    packet::PacketQueue queue{2};
    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));

    queue.close();

    const std::optional<packet::Packet> first = queue.pop();
    const std::optional<packet::Packet> second = queue.pop();
    const std::optional<packet::Packet> end = queue.pop();

    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(first->flow_id, std::uint32_t{1});
    EXPECT_EQ(second->flow_id, std::uint32_t{2});
    EXPECT_FALSE(end.has_value());
}

TEST(PacketQueueTest, RepeatedCloseCallsAreSafe)
{
    packet::PacketQueue queue{1};

    queue.close();
    queue.close();
    queue.close();

    EXPECT_TRUE(queue.is_closed());
    EXPECT_FALSE(queue.push(make_packet(1)));
    EXPECT_FALSE(queue.pop().has_value());
}

TEST(PacketQueueTest, ConsumerCompletesAfterProducerPushes)
{
    packet::PacketQueue queue{1};
    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<std::optional<packet::Packet>> result_promise;
    std::future<std::optional<packet::Packet>> result =
        result_promise.get_future();

    std::jthread consumer{[&queue, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.pop());
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "consumer did not start";
        queue.close();
        return;
    }

    // This observes that pop has not completed yet; the start signal alone is
    // not claimed to prove the exact point at which the worker begins waiting.
    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    EXPECT_TRUE(queue.push(make_packet(77)));

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "consumer did not complete after push";
        queue.close();
        return;
    }

    const std::optional<packet::Packet> output = result.get();
    ASSERT_TRUE(output.has_value());
    EXPECT_EQ(output->flow_id, std::uint32_t{77});
    queue.close();
}

TEST(PacketQueueTest, ProducerCompletesAfterCapacityBecomesAvailable)
{
    packet::PacketQueue queue{1};
    EXPECT_TRUE(queue.push(make_packet(1)));

    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<bool> result_promise;
    std::future<bool> result = result_promise.get_future();

    std::jthread producer{[&queue, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.push(make_packet(2)));
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "producer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    EXPECT_TRUE(queue.pop().has_value());

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "producer did not complete after pop";
        queue.close();
        return;
    }

    EXPECT_TRUE(result.get());
    const std::optional<packet::Packet> output = queue.pop();
    ASSERT_TRUE(output.has_value());
    EXPECT_EQ(output->flow_id, std::uint32_t{2});
    queue.close();
}

TEST(PacketQueueTest, CloseWakesConsumer)
{
    packet::PacketQueue queue{1};
    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<std::optional<packet::Packet>> result_promise;
    std::future<std::optional<packet::Packet>> result =
        result_promise.get_future();

    std::jthread consumer{[&queue, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.pop());
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "consumer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    queue.close();

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "consumer did not wake after close";
        return;
    }

    EXPECT_FALSE(result.get().has_value());
}

TEST(PacketQueueTest, CloseWakesProducerAndRejectsItsPush)
{
    packet::PacketQueue queue{1};
    EXPECT_TRUE(queue.push(make_packet(1)));

    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<bool> result_promise;
    std::future<bool> result = result_promise.get_future();

    std::jthread producer{[&queue, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.push(make_packet(2)));
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "producer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    queue.close();

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "producer did not wake after close";
        return;
    }

    EXPECT_FALSE(result.get());
    const std::optional<packet::Packet> remaining = queue.pop();
    ASSERT_TRUE(remaining.has_value());
    EXPECT_EQ(remaining->flow_id, std::uint32_t{1});
    EXPECT_FALSE(queue.pop().has_value());
}

TEST(PacketQueueTest, MultipleProducersAndConsumersDeliverEachPacketOnce)
{
    constexpr std::size_t producer_count = 4;
    constexpr std::size_t consumer_count = 3;
    constexpr std::size_t packets_per_producer = 100;
    constexpr std::size_t expected_total =
        producer_count * packets_per_producer;

    packet::PacketQueue queue{3};
    std::vector<std::size_t> producer_successes(producer_count, 0);
    std::vector<std::vector<std::uint32_t>> consumed(consumer_count);

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t consumer_index = 0;
             consumer_index < consumer_count;
             ++consumer_index) {
            consumers.emplace_back([consumer_index, &queue, &consumed] {
                while (true) {
                    std::optional<packet::Packet> packet = queue.pop();
                    if (!packet.has_value()) {
                        break;
                    }
                    consumed[consumer_index].push_back(packet->flow_id);
                }
            });
        }

        {
            std::vector<std::jthread> producers;
            producers.reserve(producer_count);
            for (std::size_t producer_index = 0;
                 producer_index < producer_count;
                 ++producer_index) {
                producers.emplace_back(
                    [producer_index, &queue, &producer_successes] {
                        std::size_t successful = 0;
                        for (std::size_t packet_index = 0;
                             packet_index < packets_per_producer;
                             ++packet_index) {
                            const std::size_t numeric_id =
                                producer_index * packets_per_producer
                                + packet_index;
                            packet::Packet packet = make_packet(
                                static_cast<std::uint32_t>(numeric_id));
                            if (queue.push(std::move(packet))) {
                                ++successful;
                            }
                        }
                        producer_successes[producer_index] = successful;
                    });
            }
        } // All producers join before close().

        queue.close();
    } // All consumers drain the queue and join before result inspection.

    std::size_t total_successful = 0;
    for (const std::size_t successful : producer_successes) {
        total_successful += successful;
    }
    EXPECT_EQ(total_successful, expected_total);

    std::vector<bool> seen(expected_total, false);
    std::size_t total_consumed = 0;
    for (const std::vector<std::uint32_t>& consumer_results : consumed) {
        for (const std::uint32_t flow_id : consumer_results) {
            ++total_consumed;
            if (flow_id >= expected_total) {
                ADD_FAILURE() << "out-of-range flow_id: " << flow_id;
                continue;
            }
            EXPECT_FALSE(seen[flow_id]) << "duplicate flow_id: " << flow_id;
            seen[flow_id] = true;
        }
    }

    EXPECT_EQ(total_consumed, expected_total);
    for (std::size_t flow_id = 0; flow_id < expected_total; ++flow_id) {
        EXPECT_TRUE(seen[flow_id]) << "missing flow_id: " << flow_id;
    }
    EXPECT_TRUE(queue.is_closed());
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueBatchTest, EmptyInputReturnsImmediately)
{
    packet::PacketQueue queue{2};
    std::vector<packet::Packet> packets;

    EXPECT_EQ(queue.push_batch(packets), std::size_t{0});
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueBatchTest, InsertsAndRemovesACompleteBatch)
{
    packet::PacketQueue queue{4};
    std::vector<packet::Packet> input;
    input.push_back(make_packet(1, {0x00, 0xFF}));
    input.push_back(make_packet(2, {0x10}));
    input.push_back(make_packet(3, {0x20, 0x30}));

    EXPECT_EQ(queue.push_batch(input), std::size_t{3});
    EXPECT_EQ(queue.size(), std::size_t{3});

    const std::vector<packet::Packet> output = queue.pop_batch(4);
    ASSERT_EQ(output.size(), std::size_t{3});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(output[0].payload,
              (std::vector<std::uint8_t>{0x00, 0xFF}));
    EXPECT_EQ(output[1].flow_id, std::uint32_t{2});
    EXPECT_EQ(output[2].flow_id, std::uint32_t{3});
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueBatchTest, PartialInsertionPreservesUnacceptedSuffix)
{
    packet::PacketQueue queue{3};
    EXPECT_TRUE(queue.push(make_packet(1)));

    std::vector<packet::Packet> input;
    input.push_back(make_packet(2, {0x02}));
    input.push_back(make_packet(3, {0x03}));
    input.push_back(make_packet(4, {0x00, 0xFF}));
    const packet::Packet unaccepted_copy = input[2];

    EXPECT_EQ(queue.push_batch(input), std::size_t{2});
    EXPECT_EQ(queue.size(), queue.capacity());
    EXPECT_EQ(input[2].flow_id, unaccepted_copy.flow_id);
    EXPECT_EQ(input[2].timestamp_ns, unaccepted_copy.timestamp_ns);
    EXPECT_EQ(input[2].payload, unaccepted_copy.payload);

    const std::vector<packet::Packet> output = queue.pop_batch(3);
    ASSERT_EQ(output.size(), std::size_t{3});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(output[1].flow_id, std::uint32_t{2});
    EXPECT_EQ(output[2].flow_id, std::uint32_t{3});
}

TEST(PacketQueueBatchTest, LargerBatchCanBeSubmittedInPartialPrefixes)
{
    packet::PacketQueue queue{3};
    std::vector<packet::Packet> input;
    for (std::uint32_t flow_id = 0; flow_id < 8; ++flow_id) {
        input.push_back(make_packet(flow_id));
    }

    std::vector<std::uint32_t> consumed_ids;
    std::size_t offset = 0;
    while (offset < input.size()) {
        std::span<packet::Packet> remaining{input};
        const std::size_t inserted =
            queue.push_batch(remaining.subspan(offset));
        EXPECT_GT(inserted, std::size_t{0});
        EXPECT_LE(queue.size(), queue.capacity());

        const std::vector<packet::Packet> output = queue.pop_batch(10);
        EXPECT_EQ(output.size(), inserted);
        for (const packet::Packet& packet : output) {
            consumed_ids.push_back(packet.flow_id);
        }
        offset += inserted;
    }

    ASSERT_EQ(consumed_ids.size(), std::size_t{8});
    for (std::size_t index = 0; index < consumed_ids.size(); ++index) {
        EXPECT_EQ(consumed_ids[index], index);
    }
}

TEST(PacketQueueBatchTest, PreservesFifoOrderingAcrossBatches)
{
    packet::PacketQueue queue{6};
    std::vector<packet::Packet> first;
    first.push_back(make_packet(10));
    first.push_back(make_packet(11));
    std::vector<packet::Packet> second;
    second.push_back(make_packet(12));
    second.push_back(make_packet(13));
    second.push_back(make_packet(14));

    EXPECT_EQ(queue.push_batch(first), std::size_t{2});
    EXPECT_EQ(queue.push_batch(second), std::size_t{3});

    const std::vector<packet::Packet> output = queue.pop_batch(6);
    ASSERT_EQ(output.size(), std::size_t{5});
    for (std::size_t index = 0; index < output.size(); ++index) {
        EXPECT_EQ(output[index].flow_id,
                  static_cast<std::uint32_t>(10 + index));
    }
}

TEST(PacketQueueBatchTest, PopReturnsAvailablePacketsWithoutFillingBatch)
{
    packet::PacketQueue queue{4};
    std::vector<packet::Packet> input;
    input.push_back(make_packet(1));
    input.push_back(make_packet(2));
    EXPECT_EQ(queue.push_batch(input), std::size_t{2});

    const std::vector<packet::Packet> output = queue.pop_batch(4);

    EXPECT_EQ(output.size(), std::size_t{2});
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueBatchTest, PopRejectsZeroMaximumCount)
{
    packet::PacketQueue queue{1};

    EXPECT_THROW(static_cast<void>(queue.pop_batch(0)), std::invalid_argument);
}

TEST(PacketQueueBatchTest, BlockedProducerWakesWhenSpaceBecomesAvailable)
{
    packet::PacketQueue queue{1};
    EXPECT_TRUE(queue.push(make_packet(1)));
    std::vector<packet::Packet> input;
    input.push_back(make_packet(2, {0x02}));
    input.push_back(make_packet(3, {0x03}));
    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<std::size_t> result_promise;
    std::future<std::size_t> result = result_promise.get_future();

    std::jthread producer{[&queue, &input, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.push_batch(input));
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch producer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    EXPECT_TRUE(queue.pop().has_value());

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch producer did not complete after space was freed";
        queue.close();
        return;
    }

    EXPECT_EQ(result.get(), std::size_t{1});
    const std::optional<packet::Packet> inserted = queue.pop();
    ASSERT_TRUE(inserted.has_value());
    EXPECT_EQ(inserted->flow_id, std::uint32_t{2});
    EXPECT_EQ(input[1].flow_id, std::uint32_t{3});
    EXPECT_EQ(input[1].payload, (std::vector<std::uint8_t>{0x03}));
    queue.close();
}

TEST(PacketQueueBatchTest, BlockedConsumerWakesWhenDataBecomesAvailable)
{
    packet::PacketQueue queue{2};
    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<std::vector<packet::Packet>> result_promise;
    std::future<std::vector<packet::Packet>> result =
        result_promise.get_future();

    std::jthread consumer{[&queue, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.pop_batch(2));
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch consumer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    std::vector<packet::Packet> input;
    input.push_back(make_packet(91, {0x00, 0xFF}));
    EXPECT_EQ(queue.push_batch(input), std::size_t{1});

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch consumer did not complete after insertion";
        queue.close();
        return;
    }

    const std::vector<packet::Packet> output = result.get();
    ASSERT_EQ(output.size(), std::size_t{1});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{91});
    EXPECT_EQ(output[0].payload,
              (std::vector<std::uint8_t>{0x00, 0xFF}));
    queue.close();
}

TEST(PacketQueueBatchTest, CloseWakesBlockedProducerWithoutMovingInput)
{
    packet::PacketQueue queue{1};
    EXPECT_TRUE(queue.push(make_packet(1)));
    std::vector<packet::Packet> input;
    input.push_back(make_packet(2, {0x02}));
    const packet::Packet original = input[0];
    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<std::size_t> result_promise;
    std::future<std::size_t> result = result_promise.get_future();

    std::jthread producer{[&queue, &input, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.push_batch(input));
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch producer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    queue.close();

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch producer did not wake after close";
        return;
    }

    EXPECT_EQ(result.get(), std::size_t{0});
    EXPECT_EQ(input[0].flow_id, original.flow_id);
    EXPECT_EQ(input[0].timestamp_ns, original.timestamp_ns);
    EXPECT_EQ(input[0].payload, original.payload);
}

TEST(PacketQueueBatchTest, CloseWakesBlockedConsumer)
{
    packet::PacketQueue queue{2};
    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<std::vector<packet::Packet>> result_promise;
    std::future<std::vector<packet::Packet>> result =
        result_promise.get_future();

    std::jthread consumer{[&queue, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.pop_batch(2));
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch consumer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    queue.close();

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch consumer did not wake after close";
        return;
    }

    EXPECT_TRUE(result.get().empty());
}

TEST(PacketQueueBatchTest, RejectsInsertionAfterCloseAndDrainsExistingPackets)
{
    packet::PacketQueue queue{3};
    std::vector<packet::Packet> queued;
    queued.push_back(make_packet(1));
    queued.push_back(make_packet(2));
    EXPECT_EQ(queue.push_batch(queued), std::size_t{2});
    queue.close();

    std::vector<packet::Packet> rejected;
    rejected.push_back(make_packet(3, {0x00, 0xFF}));
    const packet::Packet rejected_copy = rejected[0];
    EXPECT_EQ(queue.push_batch(rejected), std::size_t{0});
    EXPECT_EQ(rejected[0].flow_id, rejected_copy.flow_id);
    EXPECT_EQ(rejected[0].timestamp_ns, rejected_copy.timestamp_ns);
    EXPECT_EQ(rejected[0].payload, rejected_copy.payload);

    const std::vector<packet::Packet> drained = queue.pop_batch(10);
    ASSERT_EQ(drained.size(), std::size_t{2});
    EXPECT_EQ(drained[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(drained[1].flow_id, std::uint32_t{2});
    EXPECT_TRUE(queue.pop_batch(10).empty());
}

TEST(PacketQueueBatchTest, MixesSinglePacketAndBatchOperations)
{
    packet::PacketQueue queue{4};
    EXPECT_TRUE(queue.push(make_packet(1)));
    std::vector<packet::Packet> batch;
    batch.push_back(make_packet(2));
    batch.push_back(make_packet(3));
    EXPECT_EQ(queue.push_batch(batch), std::size_t{2});

    const std::optional<packet::Packet> first = queue.pop();
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->flow_id, std::uint32_t{1});
    EXPECT_TRUE(queue.push(make_packet(4)));

    const std::vector<packet::Packet> remaining = queue.pop_batch(4);
    ASSERT_EQ(remaining.size(), std::size_t{3});
    EXPECT_EQ(remaining[0].flow_id, std::uint32_t{2});
    EXPECT_EQ(remaining[1].flow_id, std::uint32_t{3});
    EXPECT_EQ(remaining[2].flow_id, std::uint32_t{4});
}

TEST(PacketQueueBatchTest, ConcurrentBatchesDeliverEveryPacketExactlyOnce)
{
    constexpr std::size_t producer_count = 3;
    constexpr std::size_t consumer_count = 3;
    constexpr std::size_t packets_per_producer = 80;
    constexpr std::size_t expected_total =
        producer_count * packets_per_producer;
    constexpr std::size_t consumer_batch_size = 7;

    packet::PacketQueue queue{4};
    std::vector<std::size_t> producer_successes(producer_count, 0);
    std::vector<std::vector<packet::Packet>> consumed(consumer_count);

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t consumer_index = 0;
             consumer_index < consumer_count;
             ++consumer_index) {
            consumers.emplace_back([consumer_index, &queue, &consumed] {
                while (true) {
                    std::vector<packet::Packet> batch =
                        queue.pop_batch(consumer_batch_size);
                    if (batch.empty()) {
                        break;
                    }
                    for (packet::Packet& packet : batch) {
                        consumed[consumer_index].push_back(
                            std::move(packet));
                    }
                }
            });
        }

        {
            std::vector<std::jthread> producers;
            producers.reserve(producer_count);
            for (std::size_t producer_index = 0;
                 producer_index < producer_count;
                 ++producer_index) {
                producers.emplace_back(
                    [producer_index, &queue, &producer_successes] {
                        std::vector<packet::Packet> packets;
                        packets.reserve(packets_per_producer);
                        for (std::size_t packet_index = 0;
                             packet_index < packets_per_producer;
                             ++packet_index) {
                            const std::size_t numeric_id =
                                producer_index * packets_per_producer
                                + packet_index;
                            const auto flow_id =
                                static_cast<std::uint32_t>(numeric_id);
                            packets.push_back(make_packet(
                                flow_id,
                                {static_cast<std::uint8_t>(flow_id & 0xFFU),
                                 static_cast<std::uint8_t>(
                                     (flow_id >> 8U) & 0xFFU),
                                 0x00,
                                 0xFF}));
                        }

                        std::size_t submitted = 0;
                        while (submitted < packets.size()) {
                            std::span<packet::Packet> remaining{packets};
                            const std::size_t accepted = queue.push_batch(
                                remaining.subspan(submitted));
                            if (accepted == 0) {
                                break;
                            }
                            submitted += accepted;
                        }
                        producer_successes[producer_index] = submitted;
                    });
            }
        } // All producers join before close().

        queue.close();
    } // All consumers drain and join before assertions inspect their data.

    std::size_t total_submitted = 0;
    for (const std::size_t submitted : producer_successes) {
        total_submitted += submitted;
    }
    EXPECT_EQ(total_submitted, expected_total);

    std::vector<bool> seen(expected_total, false);
    std::size_t total_consumed = 0;
    for (const std::vector<packet::Packet>& consumer_packets : consumed) {
        for (const packet::Packet& packet : consumer_packets) {
            ++total_consumed;
            if (packet.flow_id >= expected_total) {
                ADD_FAILURE() << "out-of-range flow_id: " << packet.flow_id;
                continue;
            }

            EXPECT_FALSE(seen[packet.flow_id])
                << "duplicate flow_id: " << packet.flow_id;
            seen[packet.flow_id] = true;
            const std::vector<std::uint8_t> expected_payload{
                static_cast<std::uint8_t>(packet.flow_id & 0xFFU),
                static_cast<std::uint8_t>(
                    (packet.flow_id >> 8U) & 0xFFU),
                0x00,
                0xFF};
            EXPECT_EQ(packet.payload, expected_payload);
        }
    }

    EXPECT_EQ(total_consumed, expected_total);
    for (std::size_t flow_id = 0; flow_id < expected_total; ++flow_id) {
        EXPECT_TRUE(seen[flow_id]) << "missing flow_id: " << flow_id;
    }
    EXPECT_EQ(queue.capacity(), std::size_t{4});
    EXPECT_TRUE(queue.is_closed());
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueBatchIntoTest, RemovesFifoBatchAndPreservesPacketData)
{
    packet::PacketQueue queue{4};
    EXPECT_TRUE(queue.push(make_packet(1, {0x00, 0xFF})));
    EXPECT_TRUE(queue.push(make_packet(2, {0x10, 0x20})));
    EXPECT_TRUE(queue.push(make_packet(3, {0x30})));
    std::vector<packet::Packet> output;

    const std::size_t removed = queue.pop_batch_into(output, 4);

    ASSERT_EQ(removed, std::size_t{3});
    ASSERT_EQ(output.size(), removed);
    EXPECT_EQ(output[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(output[0].timestamp_ns, std::uint64_t{100});
    EXPECT_EQ(output[0].payload,
              (std::vector<std::uint8_t>{0x00, 0xFF}));
    EXPECT_EQ(output[1].flow_id, std::uint32_t{2});
    EXPECT_EQ(output[1].payload,
              (std::vector<std::uint8_t>{0x10, 0x20}));
    EXPECT_EQ(output[2].flow_id, std::uint32_t{3});
    EXPECT_EQ(output[2].payload,
              (std::vector<std::uint8_t>{0x30}));
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueBatchIntoTest, ReturnsAvailablePartialBatch)
{
    packet::PacketQueue queue{3};
    EXPECT_TRUE(queue.push(make_packet(10)));
    EXPECT_TRUE(queue.push(make_packet(11)));
    std::vector<packet::Packet> output;

    const std::size_t removed = queue.pop_batch_into(output, 5);

    ASSERT_EQ(removed, std::size_t{2});
    ASSERT_EQ(output.size(), removed);
    EXPECT_EQ(output[0].flow_id, std::uint32_t{10});
    EXPECT_EQ(output[1].flow_id, std::uint32_t{11});
}

TEST(PacketQueueBatchIntoTest, ReusesSameOutputAcrossCalls)
{
    packet::PacketQueue queue{3};
    std::vector<packet::Packet> output;

    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));
    ASSERT_EQ(queue.pop_batch_into(output, 3), std::size_t{2});
    ASSERT_EQ(output.size(), std::size_t{2});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(output[1].flow_id, std::uint32_t{2});

    EXPECT_TRUE(queue.push(make_packet(20, {0x20})));
    ASSERT_EQ(queue.pop_batch_into(output, 3), std::size_t{1});
    ASSERT_EQ(output.size(), std::size_t{1});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{20});
    EXPECT_EQ(output[0].payload,
              (std::vector<std::uint8_t>{0x20}));
}

TEST(PacketQueueBatchIntoTest, ReusesSufficientOutputCapacityAndStorage)
{
    packet::PacketQueue queue{4};
    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));

    std::vector<packet::Packet> output;
    output.reserve(8);
    output.push_back(make_packet(99));
    const std::size_t original_capacity = output.capacity();
    const packet::Packet* const original_storage = output.data();

    const std::size_t removed = queue.pop_batch_into(output, 4);

    ASSERT_EQ(removed, std::size_t{2});
    EXPECT_EQ(output.capacity(), original_capacity);
    EXPECT_EQ(output.data(), original_storage);
}

TEST(PacketQueueBatchIntoTest, GrowsOutputCapacityForRequestedMaximum)
{
    packet::PacketQueue queue{1};
    EXPECT_TRUE(queue.push(make_packet(1)));

    std::vector<packet::Packet> output;
    output.reserve(2);
    const std::size_t original_capacity = output.capacity();
    ASSERT_LT(original_capacity, output.max_size());
    const std::size_t requested_maximum = original_capacity + 1;

    const std::size_t removed =
        queue.pop_batch_into(output, requested_maximum);

    EXPECT_EQ(removed, std::size_t{1});
    EXPECT_GE(output.capacity(), requested_maximum);
}

TEST(PacketQueueBatchIntoTest, ReplacesExistingOutputInsteadOfAppending)
{
    packet::PacketQueue queue{2};
    EXPECT_TRUE(queue.push(make_packet(7, {0x07})));
    std::vector<packet::Packet> output;
    output.push_back(make_packet(999, {0x99}));

    const std::size_t removed = queue.pop_batch_into(output, 2);

    ASSERT_EQ(removed, std::size_t{1});
    ASSERT_EQ(output.size(), std::size_t{1});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{7});
    EXPECT_EQ(output[0].payload,
              (std::vector<std::uint8_t>{0x07}));
}

TEST(PacketQueueBatchIntoTest, ZeroMaximumLeavesOutputAndQueueUnchanged)
{
    packet::PacketQueue queue{2};
    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));
    std::vector<packet::Packet> output;
    output.push_back(make_packet(99, {0x00, 0xFF}));
    const packet::Packet expected_output = output[0];
    const std::size_t original_capacity = output.capacity();
    const packet::Packet* const original_storage = output.data();

    EXPECT_THROW(
        static_cast<void>(queue.pop_batch_into(output, 0)),
        std::invalid_argument);

    ASSERT_EQ(output.size(), std::size_t{1});
    EXPECT_EQ(output[0].flow_id, expected_output.flow_id);
    EXPECT_EQ(output[0].timestamp_ns, expected_output.timestamp_ns);
    EXPECT_EQ(output[0].payload, expected_output.payload);
    EXPECT_EQ(output.capacity(), original_capacity);
    EXPECT_EQ(output.data(), original_storage);
    EXPECT_EQ(queue.size(), std::size_t{2});

    const std::optional<packet::Packet> first = queue.pop();
    const std::optional<packet::Packet> second = queue.pop();
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(first->flow_id, std::uint32_t{1});
    EXPECT_EQ(second->flow_id, std::uint32_t{2});
}

TEST(PacketQueueBatchIntoTest, EmptyOpenQueueBlocksUntilPush)
{
    packet::PacketQueue queue{2};
    std::vector<packet::Packet> output;
    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<std::size_t> result_promise;
    std::future<std::size_t> result = result_promise.get_future();

    std::jthread consumer{
        [&queue, &output, &started_promise, &result_promise] {
            started_promise.set_value();
            result_promise.set_value(queue.pop_batch_into(output, 2));
        }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch-into consumer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    EXPECT_TRUE(queue.push(make_packet(55, {0x55})));

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "batch-into consumer did not complete after push";
        queue.close();
        return;
    }

    ASSERT_EQ(result.get(), std::size_t{1});
    ASSERT_EQ(output.size(), std::size_t{1});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{55});
    EXPECT_EQ(output[0].payload,
              (std::vector<std::uint8_t>{0x55}));
    queue.close();
}

TEST(PacketQueueBatchIntoTest, BatchRemovalWakesBlockedProducer)
{
    packet::PacketQueue queue{2};
    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));
    std::promise<void> started_promise;
    std::future<void> started = started_promise.get_future();
    std::promise<bool> result_promise;
    std::future<bool> result = result_promise.get_future();

    std::jthread producer{[&queue, &started_promise, &result_promise] {
        started_promise.set_value();
        result_promise.set_value(queue.push(make_packet(3)));
    }};

    if (started.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "blocked producer did not start";
        queue.close();
        return;
    }

    EXPECT_EQ(result.wait_for(kObservationTimeout), std::future_status::timeout);
    std::vector<packet::Packet> output;
    EXPECT_EQ(queue.pop_batch_into(output, 2), std::size_t{2});

    if (result.wait_for(kCompletionTimeout) != std::future_status::ready) {
        ADD_FAILURE() << "producer did not wake after batch-into removal";
        queue.close();
        return;
    }

    EXPECT_TRUE(result.get());
    ASSERT_EQ(output.size(), std::size_t{2});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(output[1].flow_id, std::uint32_t{2});
    const std::optional<packet::Packet> inserted = queue.pop();
    ASSERT_TRUE(inserted.has_value());
    EXPECT_EQ(inserted->flow_id, std::uint32_t{3});
    queue.close();
}

TEST(PacketQueueBatchIntoTest, DrainsPacketsAfterClose)
{
    packet::PacketQueue queue{3};
    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));
    EXPECT_TRUE(queue.push(make_packet(3)));
    queue.close();
    std::vector<packet::Packet> output;

    ASSERT_EQ(queue.pop_batch_into(output, 2), std::size_t{2});
    ASSERT_EQ(output.size(), std::size_t{2});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(output[1].flow_id, std::uint32_t{2});

    ASSERT_EQ(queue.pop_batch_into(output, 2), std::size_t{1});
    ASSERT_EQ(output.size(), std::size_t{1});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{3});
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueBatchIntoTest, ClosedDrainedQueueReturnsZeroAndClearsOutput)
{
    packet::PacketQueue queue{1};
    queue.close();
    std::vector<packet::Packet> output;
    output.reserve(4);
    output.push_back(make_packet(99));
    const std::size_t original_capacity = output.capacity();

    const std::size_t removed = queue.pop_batch_into(output, 2);

    EXPECT_EQ(removed, std::size_t{0});
    EXPECT_TRUE(output.empty());
    EXPECT_EQ(output.capacity(), original_capacity);
}

TEST(PacketQueueBatchIntoTest, ConcurrentWorkerLocalBatchesDeliverExactlyOnce)
{
    constexpr std::size_t producer_count = 3;
    constexpr std::size_t consumer_count = 3;
    constexpr std::size_t packets_per_producer = 80;
    constexpr std::size_t expected_total =
        producer_count * packets_per_producer;
    constexpr std::size_t consumer_batch_size = 7;

    packet::PacketQueue queue{4};
    std::vector<std::size_t> producer_successes(producer_count, 0);
    std::vector<std::vector<packet::Packet>> consumed(consumer_count);

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t consumer_index = 0;
             consumer_index < consumer_count;
             ++consumer_index) {
            consumers.emplace_back([consumer_index, &queue, &consumed] {
                std::vector<packet::Packet> reusable_batch;
                reusable_batch.reserve(consumer_batch_size);
                while (queue.pop_batch_into(
                           reusable_batch,
                           consumer_batch_size)
                       > 0) {
                    for (packet::Packet& packet : reusable_batch) {
                        consumed[consumer_index].push_back(
                            std::move(packet));
                    }
                }
            });
        }

        {
            std::vector<std::jthread> producers;
            producers.reserve(producer_count);
            for (std::size_t producer_index = 0;
                 producer_index < producer_count;
                 ++producer_index) {
                producers.emplace_back(
                    [producer_index, &queue, &producer_successes] {
                        std::vector<packet::Packet> packets;
                        packets.reserve(packets_per_producer);
                        for (std::size_t packet_index = 0;
                             packet_index < packets_per_producer;
                             ++packet_index) {
                            const std::size_t numeric_id =
                                producer_index * packets_per_producer
                                + packet_index;
                            const auto flow_id =
                                static_cast<std::uint32_t>(numeric_id);
                            packets.push_back(make_packet(
                                flow_id,
                                {static_cast<std::uint8_t>(flow_id & 0xFFU),
                                 static_cast<std::uint8_t>(
                                     (flow_id >> 8U) & 0xFFU),
                                 0x00,
                                 0xFF}));
                        }

                        std::size_t submitted = 0;
                        while (submitted < packets.size()) {
                            std::span<packet::Packet> remaining{packets};
                            const std::size_t accepted = queue.push_batch(
                                remaining.subspan(submitted));
                            if (accepted == 0) {
                                break;
                            }
                            submitted += accepted;
                        }
                        producer_successes[producer_index] = submitted;
                    });
            }
        } // All producers join before close().

        queue.close();
    } // All consumers drain and join before assertions inspect their data.

    std::size_t total_submitted = 0;
    for (const std::size_t submitted : producer_successes) {
        total_submitted += submitted;
    }
    EXPECT_EQ(total_submitted, expected_total);

    std::vector<bool> seen(expected_total, false);
    std::size_t total_consumed = 0;
    for (const std::vector<packet::Packet>& consumer_packets : consumed) {
        for (const packet::Packet& packet : consumer_packets) {
            ++total_consumed;
            if (packet.flow_id >= expected_total) {
                ADD_FAILURE() << "out-of-range flow_id: " << packet.flow_id;
                continue;
            }

            EXPECT_FALSE(seen[packet.flow_id])
                << "duplicate flow_id: " << packet.flow_id;
            seen[packet.flow_id] = true;
            const std::vector<std::uint8_t> expected_payload{
                static_cast<std::uint8_t>(packet.flow_id & 0xFFU),
                static_cast<std::uint8_t>(
                    (packet.flow_id >> 8U) & 0xFFU),
                0x00,
                0xFF};
            EXPECT_EQ(packet.payload, expected_payload);
        }
    }

    EXPECT_EQ(total_consumed, expected_total);
    for (std::size_t flow_id = 0; flow_id < expected_total; ++flow_id) {
        EXPECT_TRUE(seen[flow_id]) << "missing flow_id: " << flow_id;
    }
    EXPECT_EQ(queue.capacity(), std::size_t{4});
    EXPECT_TRUE(queue.is_closed());
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueHandoffTest, PreservesSinglePacketFifoOrdering)
{
    packet::PacketQueue queue{
        3,
        packet::QueueNotificationPolicy::Handoff};

    EXPECT_TRUE(queue.push(make_packet(1, {0x01})));
    EXPECT_TRUE(queue.push(make_packet(2, {0x02})));
    EXPECT_TRUE(queue.push(make_packet(3, {0x03})));

    for (std::uint32_t expected_id = 1;
         expected_id <= 3;
         ++expected_id) {
        const std::optional<packet::Packet> output = queue.pop();
        ASSERT_TRUE(output.has_value());
        EXPECT_EQ(output->flow_id, expected_id);
        EXPECT_EQ(output->payload,
                  (std::vector<std::uint8_t>{
                      static_cast<std::uint8_t>(expected_id)}));
    }
}

TEST(PacketQueueHandoffTest, PreservesFifoOrderingAcrossBatches)
{
    packet::PacketQueue queue{
        6,
        packet::QueueNotificationPolicy::Handoff};
    std::vector<packet::Packet> first;
    first.push_back(make_packet(10));
    first.push_back(make_packet(11));
    std::vector<packet::Packet> second;
    second.push_back(make_packet(12));
    second.push_back(make_packet(13));
    second.push_back(make_packet(14));

    EXPECT_EQ(queue.push_batch(first), std::size_t{2});
    EXPECT_EQ(queue.push_batch(second), std::size_t{3});

    const std::vector<packet::Packet> output = queue.pop_batch(6);
    ASSERT_EQ(output.size(), std::size_t{5});
    for (std::size_t index = 0; index < output.size(); ++index) {
        EXPECT_EQ(output[index].flow_id,
                  static_cast<std::uint32_t>(10 + index));
    }
}

TEST(PacketQueueHandoffTest, PartiallyInsertsBatchAndPreservesSuffix)
{
    packet::PacketQueue queue{
        3,
        packet::QueueNotificationPolicy::Handoff};
    EXPECT_TRUE(queue.push(make_packet(1)));
    std::vector<packet::Packet> input;
    input.push_back(make_packet(2, {0x02}));
    input.push_back(make_packet(3, {0x03}));
    input.push_back(make_packet(4, {0x04}));
    const packet::Packet unaccepted = input[2];

    EXPECT_EQ(queue.push_batch(input), std::size_t{2});
    EXPECT_EQ(queue.size(), queue.capacity());
    EXPECT_EQ(input[2].flow_id, unaccepted.flow_id);
    EXPECT_EQ(input[2].timestamp_ns, unaccepted.timestamp_ns);
    EXPECT_EQ(input[2].payload, unaccepted.payload);

    const std::vector<packet::Packet> output = queue.pop_batch(3);
    ASSERT_EQ(output.size(), std::size_t{3});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(output[1].flow_id, std::uint32_t{2});
    EXPECT_EQ(output[2].flow_id, std::uint32_t{3});
}

TEST(PacketQueueHandoffTest, RemovesAvailablePartialBatch)
{
    packet::PacketQueue queue{
        4,
        packet::QueueNotificationPolicy::Handoff};
    EXPECT_TRUE(queue.push(make_packet(20)));
    EXPECT_TRUE(queue.push(make_packet(21)));

    const std::vector<packet::Packet> output = queue.pop_batch(8);

    ASSERT_EQ(output.size(), std::size_t{2});
    EXPECT_EQ(output[0].flow_id, std::uint32_t{20});
    EXPECT_EQ(output[1].flow_id, std::uint32_t{21});
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueHandoffTest, PopBatchIntoReplacesAndReusesOutputStorage)
{
    packet::PacketQueue queue{
        4,
        packet::QueueNotificationPolicy::Handoff};
    EXPECT_TRUE(queue.push(make_packet(30, {0x30})));
    EXPECT_TRUE(queue.push(make_packet(31, {0x31})));
    std::vector<packet::Packet> output;
    output.reserve(8);
    output.push_back(make_packet(999, {0xFF}));
    const std::size_t original_capacity = output.capacity();
    const packet::Packet* const original_storage = output.data();

    const std::size_t removed = queue.pop_batch_into(output, 4);

    ASSERT_EQ(removed, std::size_t{2});
    ASSERT_EQ(output.size(), removed);
    EXPECT_EQ(output[0].flow_id, std::uint32_t{30});
    EXPECT_EQ(output[0].payload,
              (std::vector<std::uint8_t>{0x30}));
    EXPECT_EQ(output[1].flow_id, std::uint32_t{31});
    EXPECT_EQ(output[1].payload,
              (std::vector<std::uint8_t>{0x31}));
    EXPECT_EQ(output.capacity(), original_capacity);
    EXPECT_EQ(output.data(), original_storage);
}

TEST(PacketQueueHandoffTest, HandlesEmptyBatchAndRejectsInvalidArguments)
{
    EXPECT_THROW(
        static_cast<void>(packet::PacketQueue{
            0,
            packet::QueueNotificationPolicy::Handoff}),
        std::invalid_argument);

    packet::PacketQueue queue{
        2,
        packet::QueueNotificationPolicy::Handoff};
    std::vector<packet::Packet> empty;
    EXPECT_EQ(queue.push_batch(empty), std::size_t{0});

    EXPECT_TRUE(queue.push(make_packet(1)));
    std::vector<packet::Packet> output;
    output.push_back(make_packet(99));
    const packet::Packet expected_output = output[0];

    EXPECT_THROW(
        static_cast<void>(queue.pop_batch(0)),
        std::invalid_argument);
    EXPECT_THROW(
        static_cast<void>(queue.pop_batch_into(output, 0)),
        std::invalid_argument);

    ASSERT_EQ(output.size(), std::size_t{1});
    EXPECT_EQ(output[0].flow_id, expected_output.flow_id);
    EXPECT_EQ(queue.size(), std::size_t{1});
}

TEST(PacketQueueHandoffTest, RejectsInsertionAfterCloseAndDrainsPackets)
{
    packet::PacketQueue queue{
        3,
        packet::QueueNotificationPolicy::Handoff};
    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));
    queue.close();
    queue.close();

    EXPECT_FALSE(queue.push(make_packet(3)));
    std::vector<packet::Packet> rejected;
    rejected.push_back(make_packet(4, {0x04}));
    const packet::Packet rejected_copy = rejected[0];
    EXPECT_EQ(queue.push_batch(rejected), std::size_t{0});
    EXPECT_EQ(rejected[0].flow_id, rejected_copy.flow_id);
    EXPECT_EQ(rejected[0].payload, rejected_copy.payload);

    const std::vector<packet::Packet> drained = queue.pop_batch(4);
    ASSERT_EQ(drained.size(), std::size_t{2});
    EXPECT_EQ(drained[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(drained[1].flow_id, std::uint32_t{2});
    EXPECT_TRUE(queue.pop_batch(4).empty());
    EXPECT_TRUE(queue.is_closed());
}

TEST(PacketQueueHandoffTest, SinglePopHandsOffAcrossConsumers)
{
    constexpr std::size_t consumer_count = 4;
    packet::PacketQueue queue{
        consumer_count,
        packet::QueueNotificationPolicy::Handoff};
    std::vector<std::promise<void>> started_promises(consumer_count);
    std::vector<std::future<void>> started;
    std::vector<std::promise<void>> done_promises(consumer_count);
    std::vector<std::future<void>> done;
    std::vector<std::vector<std::uint32_t>> consumed(consumer_count);
    started.reserve(consumer_count);
    done.reserve(consumer_count);
    for (std::size_t index = 0; index < consumer_count; ++index) {
        started.push_back(started_promises[index].get_future());
        done.push_back(done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t index = 0; index < consumer_count; ++index) {
            consumers.emplace_back(
                [index,
                 &queue,
                 &started_promises,
                 &done_promises,
                 &consumed] {
                    started_promises[index].set_value();
                    std::optional<packet::Packet> result = queue.pop();
                    if (result.has_value()) {
                        consumed[index].push_back(result->flow_id);
                    }
                    done_promises[index].set_value();
                });
        }

        if (!all_futures_ready(started, kCompletionTimeout)) {
            ADD_FAILURE() << "consumers did not all start";
            queue.close();
            return;
        }

        // These timeouts only observe non-completion; they do not prove the
        // exact instruction at which each consumer is blocked.
        for (std::future<void>& result : done) {
            EXPECT_EQ(
                result.wait_for(kObservationTimeout),
                std::future_status::timeout);
        }

        std::vector<packet::Packet> input;
        for (std::uint32_t id = 0; id < consumer_count; ++id) {
            input.push_back(make_packet(id));
        }
        const std::size_t inserted = queue.push_batch(input);
        if (inserted != consumer_count) {
            ADD_FAILURE() << "single batch insertion was incomplete";
            queue.close();
            return;
        }

        // Success must be observed before any cleanup close can help progress.
        if (!all_futures_ready(done, kCompletionTimeout)) {
            ADD_FAILURE() << "single-pop handoff did not complete";
            queue.close();
            return;
        }
    }

    std::vector<std::uint32_t> ids;
    for (const std::vector<std::uint32_t>& worker_ids : consumed) {
        ids.insert(ids.end(), worker_ids.begin(), worker_ids.end());
    }
    expect_same_flow_ids(ids, {0, 1, 2, 3});
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueHandoffTest, PopBatchHandsOffAcrossConsumers)
{
    constexpr std::size_t consumer_count = 3;
    constexpr std::size_t packets_per_consumer = 2;
    constexpr std::size_t packet_count =
        consumer_count * packets_per_consumer;
    packet::PacketQueue queue{
        packet_count,
        packet::QueueNotificationPolicy::Handoff};
    std::vector<std::promise<void>> started_promises(consumer_count);
    std::vector<std::future<void>> started;
    std::vector<std::promise<void>> done_promises(consumer_count);
    std::vector<std::future<void>> done;
    std::vector<std::vector<std::uint32_t>> consumed(consumer_count);
    for (std::size_t index = 0; index < consumer_count; ++index) {
        started.push_back(started_promises[index].get_future());
        done.push_back(done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t index = 0; index < consumer_count; ++index) {
            consumers.emplace_back(
                [index,
                 &queue,
                 &started_promises,
                 &done_promises,
                 &consumed] {
                    started_promises[index].set_value();
                    const std::vector<packet::Packet> result =
                        queue.pop_batch(packets_per_consumer);
                    for (const packet::Packet& packet : result) {
                        consumed[index].push_back(packet.flow_id);
                    }
                    done_promises[index].set_value();
                });
        }

        if (!all_futures_ready(started, kCompletionTimeout)) {
            ADD_FAILURE() << "batch consumers did not all start";
            queue.close();
            return;
        }
        for (std::future<void>& result : done) {
            EXPECT_EQ(
                result.wait_for(kObservationTimeout),
                std::future_status::timeout);
        }

        std::vector<packet::Packet> input;
        for (std::uint32_t id = 0; id < packet_count; ++id) {
            input.push_back(make_packet(id));
        }
        if (queue.push_batch(input) != packet_count) {
            ADD_FAILURE() << "batch insertion was incomplete";
            queue.close();
            return;
        }
        if (!all_futures_ready(done, kCompletionTimeout)) {
            ADD_FAILURE() << "pop_batch handoff did not complete";
            queue.close();
            return;
        }
    }

    std::vector<std::uint32_t> ids;
    for (const std::vector<std::uint32_t>& worker_ids : consumed) {
        EXPECT_EQ(worker_ids.size(), packets_per_consumer);
        ids.insert(ids.end(), worker_ids.begin(), worker_ids.end());
    }
    expect_same_flow_ids(ids, {0, 1, 2, 3, 4, 5});
}

TEST(PacketQueueHandoffTest, PopBatchIntoHandsOffAcrossConsumers)
{
    constexpr std::size_t consumer_count = 3;
    constexpr std::size_t packets_per_consumer = 2;
    constexpr std::size_t packet_count =
        consumer_count * packets_per_consumer;
    packet::PacketQueue queue{
        packet_count,
        packet::QueueNotificationPolicy::Handoff};
    std::vector<std::promise<void>> started_promises(consumer_count);
    std::vector<std::future<void>> started;
    std::vector<std::promise<void>> done_promises(consumer_count);
    std::vector<std::future<void>> done;
    std::vector<std::vector<std::uint32_t>> consumed(consumer_count);
    for (std::size_t index = 0; index < consumer_count; ++index) {
        started.push_back(started_promises[index].get_future());
        done.push_back(done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t index = 0; index < consumer_count; ++index) {
            consumers.emplace_back(
                [index,
                 &queue,
                 &started_promises,
                 &done_promises,
                 &consumed] {
                    std::vector<packet::Packet> output;
                    output.reserve(packets_per_consumer);
                    started_promises[index].set_value();
                    const std::size_t removed = queue.pop_batch_into(
                        output,
                        packets_per_consumer);
                    for (std::size_t item = 0; item < removed; ++item) {
                        consumed[index].push_back(output[item].flow_id);
                    }
                    done_promises[index].set_value();
                });
        }

        if (!all_futures_ready(started, kCompletionTimeout)) {
            ADD_FAILURE() << "batch-into consumers did not all start";
            queue.close();
            return;
        }
        for (std::future<void>& result : done) {
            EXPECT_EQ(
                result.wait_for(kObservationTimeout),
                std::future_status::timeout);
        }

        std::vector<packet::Packet> input;
        for (std::uint32_t id = 0; id < packet_count; ++id) {
            input.push_back(make_packet(id));
        }
        if (queue.push_batch(input) != packet_count) {
            ADD_FAILURE() << "batch insertion was incomplete";
            queue.close();
            return;
        }
        if (!all_futures_ready(done, kCompletionTimeout)) {
            ADD_FAILURE() << "pop_batch_into handoff did not complete";
            queue.close();
            return;
        }
    }

    std::vector<std::uint32_t> ids;
    for (const std::vector<std::uint32_t>& worker_ids : consumed) {
        EXPECT_EQ(worker_ids.size(), packets_per_consumer);
        ids.insert(ids.end(), worker_ids.begin(), worker_ids.end());
    }
    expect_same_flow_ids(ids, {0, 1, 2, 3, 4, 5});
}

TEST(PacketQueueHandoffTest, MixedRemovalApisHandOffAcrossConsumers)
{
    constexpr std::size_t consumer_count = 3;
    constexpr std::size_t packet_count = 6;
    packet::PacketQueue queue{
        packet_count,
        packet::QueueNotificationPolicy::Handoff};
    std::vector<std::promise<void>> started_promises(consumer_count);
    std::vector<std::future<void>> started;
    std::vector<std::promise<void>> done_promises(consumer_count);
    std::vector<std::future<void>> done;
    std::vector<std::vector<std::uint32_t>> consumed(consumer_count);
    for (std::size_t index = 0; index < consumer_count; ++index) {
        started.push_back(started_promises[index].get_future());
        done.push_back(done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t index = 0; index < consumer_count; ++index) {
            consumers.emplace_back(
                [index,
                 &queue,
                 &started_promises,
                 &done_promises,
                 &consumed] {
                    started_promises[index].set_value();
                    if (index == 0) {
                        std::optional<packet::Packet> packet = queue.pop();
                        if (packet.has_value()) {
                            consumed[index].push_back(packet->flow_id);
                        }
                    } else if (index == 1) {
                        const std::vector<packet::Packet> packets =
                            queue.pop_batch(2);
                        for (const packet::Packet& packet : packets) {
                            consumed[index].push_back(packet.flow_id);
                        }
                    } else {
                        std::vector<packet::Packet> packets;
                        const std::size_t removed =
                            queue.pop_batch_into(packets, 3);
                        for (std::size_t item = 0;
                             item < removed;
                             ++item) {
                            consumed[index].push_back(
                                packets[item].flow_id);
                        }
                    }
                    done_promises[index].set_value();
                });
        }

        if (!all_futures_ready(started, kCompletionTimeout)) {
            ADD_FAILURE() << "mixed consumers did not all start";
            queue.close();
            return;
        }
        for (std::future<void>& result : done) {
            EXPECT_EQ(
                result.wait_for(kObservationTimeout),
                std::future_status::timeout);
        }

        std::vector<packet::Packet> input;
        for (std::uint32_t id = 0; id < packet_count; ++id) {
            input.push_back(make_packet(id));
        }
        if (queue.push_batch(input) != packet_count) {
            ADD_FAILURE() << "batch insertion was incomplete";
            queue.close();
            return;
        }
        if (!all_futures_ready(done, kCompletionTimeout)) {
            ADD_FAILURE() << "mixed consumer handoff did not complete";
            queue.close();
            return;
        }
    }

    EXPECT_EQ(consumed[0].size(), std::size_t{1});
    EXPECT_EQ(consumed[1].size(), std::size_t{2});
    EXPECT_EQ(consumed[2].size(), std::size_t{3});
    std::vector<std::uint32_t> ids;
    for (const std::vector<std::uint32_t>& worker_ids : consumed) {
        ids.insert(ids.end(), worker_ids.begin(), worker_ids.end());
    }
    expect_same_flow_ids(ids, {0, 1, 2, 3, 4, 5});
}

TEST(PacketQueueHandoffTest, BatchRemovalHandsOffAcrossSinglePushProducers)
{
    constexpr std::size_t producer_count = 3;
    constexpr std::size_t capacity = 6;
    packet::PacketQueue queue{
        capacity,
        packet::QueueNotificationPolicy::Handoff};
    for (std::uint32_t id = 0; id < capacity; ++id) {
        EXPECT_TRUE(queue.push(make_packet(id)));
    }
    std::vector<std::promise<void>> started_promises(producer_count);
    std::vector<std::future<void>> started;
    std::vector<std::promise<void>> done_promises(producer_count);
    std::vector<std::future<void>> done;
    std::vector<std::size_t> successes(producer_count, 0);
    for (std::size_t index = 0; index < producer_count; ++index) {
        started.push_back(started_promises[index].get_future());
        done.push_back(done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> producers;
        producers.reserve(producer_count);
        for (std::size_t index = 0; index < producer_count; ++index) {
            producers.emplace_back(
                [index,
                 &queue,
                 &started_promises,
                 &done_promises,
                 &successes] {
                    started_promises[index].set_value();
                    successes[index] = queue.push(make_packet(
                        static_cast<std::uint32_t>(100 + index)));
                    done_promises[index].set_value();
                });
        }

        if (!all_futures_ready(started, kCompletionTimeout)) {
            ADD_FAILURE() << "producers did not all start";
            queue.close();
            return;
        }
        for (std::future<void>& result : done) {
            EXPECT_EQ(
                result.wait_for(kObservationTimeout),
                std::future_status::timeout);
        }

        const std::vector<packet::Packet> removed =
            queue.pop_batch(producer_count);
        if (removed.size() != producer_count) {
            ADD_FAILURE() << "batch removal did not free planned capacity";
            queue.close();
            return;
        }
        if (!all_futures_ready(done, kCompletionTimeout)) {
            ADD_FAILURE() << "single-push producer handoff did not complete";
            queue.close();
            return;
        }
    }

    for (const std::size_t success : successes) {
        EXPECT_EQ(success, std::size_t{1});
    }
    EXPECT_EQ(queue.size(), capacity);
    const std::vector<packet::Packet> remaining = queue.pop_batch(capacity);
    std::vector<std::uint32_t> ids;
    for (const packet::Packet& packet : remaining) {
        ids.push_back(packet.flow_id);
    }
    expect_same_flow_ids(ids, {3, 4, 5, 100, 101, 102});
}

TEST(PacketQueueHandoffTest, BatchRemovalHandsOffAcrossBatchProducers)
{
    constexpr std::size_t producer_count = 3;
    constexpr std::size_t packets_per_producer = 2;
    constexpr std::size_t capacity = 12;
    packet::PacketQueue queue{
        capacity,
        packet::QueueNotificationPolicy::Handoff};
    for (std::uint32_t id = 0; id < capacity; ++id) {
        EXPECT_TRUE(queue.push(make_packet(id)));
    }
    std::vector<std::vector<packet::Packet>> inputs(producer_count);
    for (std::size_t producer = 0;
         producer < producer_count;
         ++producer) {
        for (std::size_t item = 0;
             item < packets_per_producer;
             ++item) {
            inputs[producer].push_back(make_packet(
                static_cast<std::uint32_t>(
                    100 + producer * packets_per_producer + item)));
        }
    }
    std::vector<std::promise<void>> started_promises(producer_count);
    std::vector<std::future<void>> started;
    std::vector<std::promise<void>> done_promises(producer_count);
    std::vector<std::future<void>> done;
    std::vector<std::size_t> inserted(producer_count, 0);
    for (std::size_t index = 0; index < producer_count; ++index) {
        started.push_back(started_promises[index].get_future());
        done.push_back(done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> producers;
        producers.reserve(producer_count);
        for (std::size_t index = 0; index < producer_count; ++index) {
            producers.emplace_back(
                [index,
                 &queue,
                 &inputs,
                 &started_promises,
                 &done_promises,
                 &inserted] {
                    started_promises[index].set_value();
                    inserted[index] = queue.push_batch(inputs[index]);
                    done_promises[index].set_value();
                });
        }

        if (!all_futures_ready(started, kCompletionTimeout)) {
            ADD_FAILURE() << "batch producers did not all start";
            queue.close();
            return;
        }
        for (std::future<void>& result : done) {
            EXPECT_EQ(
                result.wait_for(kObservationTimeout),
                std::future_status::timeout);
        }

        const std::vector<packet::Packet> removed = queue.pop_batch(
            producer_count * packets_per_producer);
        if (removed.size()
            != producer_count * packets_per_producer) {
            ADD_FAILURE() << "batch removal did not free planned capacity";
            queue.close();
            return;
        }
        if (!all_futures_ready(done, kCompletionTimeout)) {
            ADD_FAILURE() << "batch-producer handoff did not complete";
            queue.close();
            return;
        }
    }

    for (const std::size_t count : inserted) {
        EXPECT_EQ(count, packets_per_producer);
    }
    EXPECT_EQ(queue.size(), capacity);
    const std::vector<packet::Packet> remaining = queue.pop_batch(capacity);
    std::vector<std::uint32_t> ids;
    for (const packet::Packet& packet : remaining) {
        ids.push_back(packet.flow_id);
    }
    expect_same_flow_ids(
        ids,
        {6, 7, 8, 9, 10, 11, 100, 101, 102, 103, 104, 105});
}

TEST(PacketQueueHandoffTest, CloseEmptyQueueReleasesAllConsumers)
{
    constexpr std::size_t consumer_count = 4;
    packet::PacketQueue queue{
        2,
        packet::QueueNotificationPolicy::Handoff};
    std::vector<std::promise<void>> started_promises(consumer_count);
    std::vector<std::future<void>> started;
    std::vector<std::promise<void>> done_promises(consumer_count);
    std::vector<std::future<void>> done;
    std::vector<std::size_t> received(consumer_count, 1);
    for (std::size_t index = 0; index < consumer_count; ++index) {
        started.push_back(started_promises[index].get_future());
        done.push_back(done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t index = 0; index < consumer_count; ++index) {
            consumers.emplace_back(
                [index,
                 &queue,
                 &started_promises,
                 &done_promises,
                 &received] {
                    started_promises[index].set_value();
                    received[index] = queue.pop().has_value();
                    done_promises[index].set_value();
                });
        }

        if (!all_futures_ready(started, kCompletionTimeout)) {
            ADD_FAILURE() << "consumers did not all start";
            queue.close();
            return;
        }
        for (std::future<void>& result : done) {
            EXPECT_EQ(
                result.wait_for(kObservationTimeout),
                std::future_status::timeout);
        }

        queue.close();
        queue.close();
        if (!all_futures_ready(done, kCompletionTimeout)) {
            ADD_FAILURE() << "close did not release all consumers";
            queue.close();
            return;
        }
    }

    for (const std::size_t result : received) {
        EXPECT_EQ(result, std::size_t{0});
    }
    EXPECT_TRUE(queue.is_closed());
    EXPECT_TRUE(queue.empty());
}

TEST(PacketQueueHandoffTest, CloseFullQueueReleasesAllProducersAndDrains)
{
    constexpr std::size_t producer_count = 4;
    packet::PacketQueue queue{
        2,
        packet::QueueNotificationPolicy::Handoff};
    EXPECT_TRUE(queue.push(make_packet(1)));
    EXPECT_TRUE(queue.push(make_packet(2)));
    std::vector<std::promise<void>> started_promises(producer_count);
    std::vector<std::future<void>> started;
    std::vector<std::promise<void>> done_promises(producer_count);
    std::vector<std::future<void>> done;
    std::vector<std::size_t> accepted(producer_count, 1);
    for (std::size_t index = 0; index < producer_count; ++index) {
        started.push_back(started_promises[index].get_future());
        done.push_back(done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> producers;
        producers.reserve(producer_count);
        for (std::size_t index = 0; index < producer_count; ++index) {
            producers.emplace_back(
                [index,
                 &queue,
                 &started_promises,
                 &done_promises,
                 &accepted] {
                    started_promises[index].set_value();
                    accepted[index] = queue.push(make_packet(
                        static_cast<std::uint32_t>(100 + index)));
                    done_promises[index].set_value();
                });
        }

        if (!all_futures_ready(started, kCompletionTimeout)) {
            ADD_FAILURE() << "producers did not all start";
            queue.close();
            return;
        }
        for (std::future<void>& result : done) {
            EXPECT_EQ(
                result.wait_for(kObservationTimeout),
                std::future_status::timeout);
        }

        queue.close();
        queue.close();
        if (!all_futures_ready(done, kCompletionTimeout)) {
            ADD_FAILURE() << "close did not release all producers";
            queue.close();
            return;
        }
    }

    for (const std::size_t result : accepted) {
        EXPECT_EQ(result, std::size_t{0});
    }
    const std::vector<packet::Packet> drained = queue.pop_batch(4);
    ASSERT_EQ(drained.size(), std::size_t{2});
    EXPECT_EQ(drained[0].flow_id, std::uint32_t{1});
    EXPECT_EQ(drained[1].flow_id, std::uint32_t{2});
    EXPECT_TRUE(queue.pop_batch(4).empty());
}

TEST(PacketQueueHandoffTest, MpmcBatchesDeliverEveryPacketExactlyOnce)
{
    constexpr std::size_t producer_count = 4;
    constexpr std::size_t consumer_count = 4;
    constexpr std::size_t packets_per_producer = 40;
    constexpr std::size_t expected_total =
        producer_count * packets_per_producer;
    constexpr std::size_t queue_capacity = 3;
    constexpr std::size_t consumer_batch_size = 5;

    packet::PacketQueue queue{
        queue_capacity,
        packet::QueueNotificationPolicy::Handoff};
    std::vector<std::size_t> submitted(producer_count, 0);
    std::vector<std::size_t> capacity_violations(producer_count, 0);
    std::vector<std::vector<packet::Packet>> consumed(consumer_count);
    std::vector<std::promise<void>> producer_done_promises(producer_count);
    std::vector<std::future<void>> producer_done;
    std::vector<std::promise<void>> consumer_done_promises(consumer_count);
    std::vector<std::future<void>> consumer_done;
    for (std::size_t index = 0; index < producer_count; ++index) {
        producer_done.push_back(
            producer_done_promises[index].get_future());
    }
    for (std::size_t index = 0; index < consumer_count; ++index) {
        consumer_done.push_back(
            consumer_done_promises[index].get_future());
    }

    {
        std::vector<std::jthread> consumers;
        consumers.reserve(consumer_count);
        for (std::size_t consumer = 0;
             consumer < consumer_count;
             ++consumer) {
            consumers.emplace_back(
                [consumer,
                 &queue,
                 &consumed,
                 &consumer_done_promises] {
                    std::vector<packet::Packet> output;
                    output.reserve(consumer_batch_size);
                    while (queue.pop_batch_into(
                               output,
                               consumer_batch_size)
                           > 0) {
                        for (packet::Packet& packet : output) {
                            consumed[consumer].push_back(
                                std::move(packet));
                        }
                    }
                    consumer_done_promises[consumer].set_value();
                });
        }

        std::vector<std::jthread> producers;
        producers.reserve(producer_count);
        for (std::size_t producer = 0;
             producer < producer_count;
             ++producer) {
            producers.emplace_back(
                [producer,
                 &queue,
                 &submitted,
                 &capacity_violations,
                 &producer_done_promises] {
                    std::vector<packet::Packet> packets;
                    packets.reserve(packets_per_producer);
                    for (std::size_t packet_index = 0;
                         packet_index < packets_per_producer;
                         ++packet_index) {
                        const std::size_t numeric_id =
                            producer * packets_per_producer + packet_index;
                        const auto flow_id =
                            static_cast<std::uint32_t>(numeric_id);
                        packets.push_back(make_packet(
                            flow_id,
                            {static_cast<std::uint8_t>(flow_id & 0xFFU),
                             static_cast<std::uint8_t>(
                                 (flow_id >> 8U) & 0xFFU),
                             0xA5,
                             0x5A}));
                    }

                    std::size_t offset = 0;
                    while (offset < packets.size()) {
                        std::span<packet::Packet> remaining{packets};
                        const std::size_t accepted = queue.push_batch(
                            remaining.subspan(offset));
                        if (accepted == 0) {
                            break;
                        }
                        offset += accepted;
                        if (queue.size() > queue.capacity()) {
                            capacity_violations[producer] += 1;
                        }
                    }
                    submitted[producer] = offset;
                    producer_done_promises[producer].set_value();
                });
        }

        if (!all_futures_ready(producer_done, kCompletionTimeout)) {
            ADD_FAILURE() << "MPMC producers did not complete";
            queue.close();
            return;
        }

        // No consumer close notification is issued until every producer has
        // completed all partial-insertion retries.
        queue.close();
        if (!all_futures_ready(consumer_done, kCompletionTimeout)) {
            ADD_FAILURE() << "MPMC consumers did not drain after close";
            queue.close();
            return;
        }
    }

    std::size_t total_submitted = 0;
    for (std::size_t producer = 0;
         producer < producer_count;
         ++producer) {
        EXPECT_EQ(submitted[producer], packets_per_producer);
        EXPECT_EQ(capacity_violations[producer], std::size_t{0});
        total_submitted += submitted[producer];
    }
    EXPECT_EQ(total_submitted, expected_total);

    std::vector<bool> seen(expected_total, false);
    std::size_t total_consumed = 0;
    for (const std::vector<packet::Packet>& worker_packets : consumed) {
        for (const packet::Packet& packet : worker_packets) {
            ++total_consumed;
            if (packet.flow_id >= expected_total) {
                ADD_FAILURE() << "out-of-range flow_id: " << packet.flow_id;
                continue;
            }
            EXPECT_FALSE(seen[packet.flow_id])
                << "duplicate flow_id: " << packet.flow_id;
            seen[packet.flow_id] = true;
            const std::vector<std::uint8_t> expected_payload{
                static_cast<std::uint8_t>(packet.flow_id & 0xFFU),
                static_cast<std::uint8_t>(
                    (packet.flow_id >> 8U) & 0xFFU),
                0xA5,
                0x5A};
            EXPECT_EQ(packet.payload, expected_payload);
        }
    }

    EXPECT_EQ(total_consumed, expected_total);
    for (std::size_t id = 0; id < expected_total; ++id) {
        EXPECT_TRUE(seen[id]) << "missing flow_id: " << id;
    }
    EXPECT_EQ(queue.capacity(), queue_capacity);
    EXPECT_TRUE(queue.is_closed());
    EXPECT_TRUE(queue.empty());
}
