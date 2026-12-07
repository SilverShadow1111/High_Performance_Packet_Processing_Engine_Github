#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "packet/packet_queue.hpp"
#include "packet/processor.hpp"
#include "packet/serialization.hpp"

#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <iomanip>
#include <iostream>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <syncstream>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace {

constexpr std::uint16_t kPort = 9000;
constexpr std::size_t kBufferSize = 2048;
constexpr std::size_t kWireHeaderSize = 12;
constexpr std::size_t kDefaultQueueCapacity = 4096;
constexpr std::size_t kDefaultWorkerCount = 1;
constexpr std::size_t kMaximumWorkerCount = 256;
constexpr std::size_t kDefaultBatchSize = 1;
constexpr std::size_t kMaximumBatchSize = 1024;
constexpr std::size_t kDefaultIoBatchSize = 1;
constexpr std::size_t kMaximumIoBatchSize = 1024;
constexpr long kReceiveTimeoutMicroseconds = 200'000;
constexpr double kBytesPerMegabyte = 1'000'000.0;

using DatagramBuffer = std::array<std::uint8_t, kBufferSize>;

std::atomic<bool> g_shutdown_requested{false};

static_assert(
    std::atomic<bool>::is_always_lock_free,
    "Shutdown flag must be lock-free"
);

void handle_sigint(int) noexcept
{
    g_shutdown_requested.store(
        true,
        std::memory_order_relaxed
    );
}

class SocketHandle {
public:
    explicit SocketHandle(int file_descriptor) noexcept
        : file_descriptor_{file_descriptor}
    {
    }

    ~SocketHandle()
    {
        if (file_descriptor_ >= 0) {
            ::close(file_descriptor_);
        }
    }

    SocketHandle(const SocketHandle&) = delete;
    SocketHandle& operator=(const SocketHandle&) = delete;

    [[nodiscard]] int get() const noexcept
    {
        return file_descriptor_;
    }

private:
    int file_descriptor_;
};

struct ReceiverOptions {
    bool quiet{false};
    bool pipeline{false};
    bool reuse_payload_buffer{false};
    bool reuse_consumer_buffer{false};
    bool queue_capacity_was_set{false};
    bool queue_notification_was_set{false};
    bool worker_count_was_set{false};
    bool batch_size_was_set{false};
    bool io_batch_size_was_set{false};
    bool reuse_payload_buffer_was_set{false};
    bool reuse_consumer_buffer_was_set{false};
    packet::QueueNotificationPolicy queue_notification{
        packet::QueueNotificationPolicy::Broadcast};
    std::size_t queue_capacity{kDefaultQueueCapacity};
    std::size_t worker_count{kDefaultWorkerCount};
    std::size_t batch_size{kDefaultBatchSize};
    std::size_t io_batch_size{kDefaultIoBatchSize};
};

struct PipelineWorkerState {
    packet::PacketProcessor processor;
    std::chrono::steady_clock::time_point last_processing_end_time{};
    std::uint64_t dequeue_operations{0};
    std::uint64_t consumer_buffer_capacity_growth_events{0};
    std::exception_ptr exception;
};

void print_usage(const char* program_name)
{
    std::cerr
        << "Usage: " << program_name
        << " [--quiet] [--pipeline] [--queue-capacity PACKETS]"
           " [--queue-notification broadcast|handoff]"
           " [--workers COUNT] [--batch-size COUNT]"
           " [--io-batch-size COUNT] [--reuse-payload-buffer]"
           " [--reuse-consumer-buffer]\n";
}

[[nodiscard]] bool parse_positive_size(
    std::string_view text,
    std::size_t& value)
{
    if (text.empty()) {
        return false;
    }

    std::uint64_t parsed_value = 0;
    const char* const begin = text.data();
    const char* const end = begin + text.size();
    const auto result = std::from_chars(begin, end, parsed_value);

    if (result.ec != std::errc{} || result.ptr != end || parsed_value == 0) {
        return false;
    }

    if (parsed_value > std::numeric_limits<std::size_t>::max()) {
        return false;
    }

    value = static_cast<std::size_t>(parsed_value);
    return true;
}

[[nodiscard]] bool parse_options(
    int argc,
    char* argv[],
    ReceiverOptions& options)
{
    bool quiet_was_set = false;
    bool pipeline_was_set = false;

    for (int index = 1; index < argc; ++index) {
        const std::string_view argument{argv[index]};

        if (argument == "--quiet") {
            if (quiet_was_set) {
                std::cerr << "Duplicate option: --quiet\n";
                return false;
            }
            quiet_was_set = true;
            options.quiet = true;
            continue;
        }

        if (argument == "--pipeline") {
            if (pipeline_was_set) {
                std::cerr << "Duplicate option: --pipeline\n";
                return false;
            }
            pipeline_was_set = true;
            options.pipeline = true;
            continue;
        }

        if (argument == "--reuse-payload-buffer") {
            if (options.reuse_payload_buffer_was_set) {
                std::cerr << "Duplicate option: --reuse-payload-buffer\n";
                return false;
            }
            options.reuse_payload_buffer_was_set = true;
            options.reuse_payload_buffer = true;
            continue;
        }

        if (argument == "--reuse-consumer-buffer") {
            if (options.reuse_consumer_buffer_was_set) {
                std::cerr << "Duplicate option: --reuse-consumer-buffer\n";
                return false;
            }
            options.reuse_consumer_buffer_was_set = true;
            options.reuse_consumer_buffer = true;
            continue;
        }

        if (argument == "--queue-capacity") {
            if (options.queue_capacity_was_set) {
                std::cerr << "Duplicate option: --queue-capacity\n";
                return false;
            }

            if (index + 1 >= argc
                || std::string_view{argv[index + 1]}.starts_with("--")) {
                std::cerr << "--queue-capacity requires a positive integer\n";
                return false;
            }

            ++index;
            if (!parse_positive_size(argv[index], options.queue_capacity)) {
                std::cerr << "Invalid queue capacity: " << argv[index] << '\n';
                return false;
            }
            options.queue_capacity_was_set = true;
            continue;
        }

        if (argument == "--queue-notification") {
            if (options.queue_notification_was_set) {
                std::cerr << "Duplicate option: --queue-notification\n";
                return false;
            }

            if (index + 1 >= argc
                || std::string_view{argv[index + 1]}.starts_with("--")) {
                std::cerr << "--queue-notification requires broadcast or "
                             "handoff\n";
                return false;
            }

            ++index;
            const std::string_view policy{argv[index]};
            if (policy == "broadcast") {
                options.queue_notification =
                    packet::QueueNotificationPolicy::Broadcast;
            } else if (policy == "handoff") {
                options.queue_notification =
                    packet::QueueNotificationPolicy::Handoff;
            } else {
                std::cerr << "Invalid queue notification policy: "
                          << policy
                          << " (expected broadcast or handoff)\n";
                return false;
            }
            options.queue_notification_was_set = true;
            continue;
        }

        if (argument == "--workers") {
            if (options.worker_count_was_set) {
                std::cerr << "Duplicate option: --workers\n";
                return false;
            }

            if (index + 1 >= argc
                || std::string_view{argv[index + 1]}.starts_with("--")) {
                std::cerr << "--workers requires an integer from 1 through "
                          << kMaximumWorkerCount << '\n';
                return false;
            }

            ++index;
            if (!parse_positive_size(argv[index], options.worker_count)
                || options.worker_count > kMaximumWorkerCount) {
                std::cerr << "Invalid worker count: " << argv[index]
                          << " (expected 1 through "
                          << kMaximumWorkerCount << ")\n";
                return false;
            }
            options.worker_count_was_set = true;
            continue;
        }

        if (argument == "--batch-size") {
            if (options.batch_size_was_set) {
                std::cerr << "Duplicate option: --batch-size\n";
                return false;
            }

            if (index + 1 >= argc
                || std::string_view{argv[index + 1]}.starts_with("--")) {
                std::cerr << "--batch-size requires an integer from 1 through "
                          << kMaximumBatchSize << '\n';
                return false;
            }

            ++index;
            if (!parse_positive_size(argv[index], options.batch_size)
                || options.batch_size > kMaximumBatchSize) {
                std::cerr << "Invalid batch size: " << argv[index]
                          << " (expected 1 through "
                          << kMaximumBatchSize << ")\n";
                return false;
            }
            options.batch_size_was_set = true;
            continue;
        }

        if (argument == "--io-batch-size") {
            if (options.io_batch_size_was_set) {
                std::cerr << "Duplicate option: --io-batch-size\n";
                return false;
            }

            if (index + 1 >= argc
                || std::string_view{argv[index + 1]}.starts_with("--")) {
                std::cerr
                    << "--io-batch-size requires an integer from 1 through "
                    << kMaximumIoBatchSize << '\n';
                return false;
            }

            ++index;
            if (!parse_positive_size(argv[index], options.io_batch_size)
                || options.io_batch_size > kMaximumIoBatchSize) {
                std::cerr << "Invalid I/O batch size: " << argv[index]
                          << " (expected 1 through "
                          << kMaximumIoBatchSize << ")\n";
                return false;
            }
            options.io_batch_size_was_set = true;
            continue;
        }

        std::cerr << "Unknown option: " << argument << '\n';
        return false;
    }

    if (options.queue_capacity_was_set && !options.pipeline) {
        std::cerr << "--queue-capacity requires --pipeline\n";
        return false;
    }

    if (options.queue_notification_was_set && !options.pipeline) {
        std::cerr << "--queue-notification requires --pipeline\n";
        return false;
    }

    if (options.worker_count_was_set && !options.pipeline) {
        std::cerr << "--workers requires --pipeline\n";
        return false;
    }

    if (options.batch_size_was_set && !options.pipeline) {
        std::cerr << "--batch-size requires --pipeline\n";
        return false;
    }

    if (options.io_batch_size_was_set && !options.pipeline) {
        std::cerr << "--io-batch-size requires --pipeline\n";
        return false;
    }

    if (options.reuse_payload_buffer && options.reuse_consumer_buffer) {
        std::cerr << "--reuse-payload-buffer and --reuse-consumer-buffer "
                     "cannot be enabled together\n";
        return false;
    }

    if (options.reuse_payload_buffer && options.pipeline) {
        std::cerr << "--reuse-payload-buffer is only valid without "
                     "--pipeline\n";
        return false;
    }

    if (options.reuse_consumer_buffer && !options.pipeline) {
        std::cerr << "--reuse-consumer-buffer requires --pipeline\n";
        return false;
    }

    if (options.reuse_consumer_buffer && options.batch_size <= 1) {
        std::cerr << "--reuse-consumer-buffer requires --batch-size greater "
                     "than 1\n";
        return false;
    }

    return true;
}

[[nodiscard]] bool flush_pending_batch(
    packet::PacketQueue& queue,
    std::vector<packet::Packet>& pending_packets,
    std::uint64_t& enqueued_packets,
    std::uint64_t& enqueue_operations)
{
    if (pending_packets.empty()) {
        return true;
    }

    std::span<packet::Packet> remaining{pending_packets};
    while (!remaining.empty()) {
        // push_batch() may accept only the prefix that currently fits.
        // If it throws after a partial insertion, do not clear or retry the
        // original batch: its successful prefix cannot be recovered from a
        // return value. The caller's exceptional shutdown path closes the
        // queue and does not claim normal accounting consistency.
        const std::size_t accepted = queue.push_batch(remaining);
        if (accepted == 0) {
            return false;
        }

        enqueued_packets += accepted;
        ++enqueue_operations;
        remaining = remaining.subspan(accepted);
    }

    pending_packets.clear();
    return true;
}

[[nodiscard]] bool receive_accounting_is_consistent(
    std::uint64_t received_datagrams,
    std::uint64_t receive_calls,
    std::uint64_t successful_receive_calls,
    std::size_t io_batch_size)
{
    if (io_batch_size == 0
        || successful_receive_calls > receive_calls
        || successful_receive_calls > received_datagrams) {
        return false;
    }

    if (successful_receive_calls == 0) {
        return received_datagrams == 0;
    }

    const std::uint64_t batch_size =
        static_cast<std::uint64_t>(io_batch_size);
    const std::uint64_t maximum_value =
        std::numeric_limits<std::uint64_t>::max();

    if (successful_receive_calls <= maximum_value / batch_size
        && received_datagrams > successful_receive_calls * batch_size) {
        return false;
    }

    return io_batch_size != 1
        || received_datagrams == successful_receive_calls;
}

void print_processed_packet(
    std::ostream& output,
    const packet::Packet& received_packet,
    std::size_t serialized_size,
    const packet::ProcessingStats& processing_stats,
    std::optional<std::size_t> worker_id)
{
    if (worker_id.has_value()) {
        output << "Worker " << *worker_id << " packet report:\n";
    }
    output << "Received " << serialized_size << " bytes\n";
    output << "flow_id: " << received_packet.flow_id << '\n';
    output << "timestamp_ns: " << received_packet.timestamp_ns << '\n';
    output << "payload_size: " << received_packet.payload_size() << '\n';
    output << "payload: ";
    if (!received_packet.payload.empty()) {
        output.write(
            reinterpret_cast<const char*>(received_packet.payload.data()),
            static_cast<std::streamsize>(received_packet.payload.size()));
    }
    output << '\n';
    if (worker_id.has_value()) {
        output << "worker_local_processed_packets: "
               << processing_stats.processed_packets << '\n';
        output << "worker_local_processed_payload_bytes: "
               << processing_stats.processed_payload_bytes << '\n';
    } else {
        output << "processed_packets: "
               << processing_stats.processed_packets << '\n';
        output << "processed_payload_bytes: "
               << processing_stats.processed_payload_bytes << '\n';
    }
}

void print_final_statistics(
    const packet::ProcessingStats& final_stats,
    bool timing_started,
    std::chrono::steady_clock::time_point first_valid_receive_time,
    std::chrono::steady_clock::time_point last_processing_end_time,
    bool pipeline_mode,
    std::uint64_t received_valid_packets,
    std::uint64_t enqueued_packets,
    std::uint64_t enqueue_operations,
    std::uint64_t dequeue_operations,
    std::uint64_t received_datagrams,
    std::uint64_t receive_calls,
    std::uint64_t successful_receive_calls,
    std::uint64_t payload_capacity_growth_events,
    std::uint64_t consumer_buffer_capacity_growth_events)
{
    double elapsed_seconds = 0.0;
    const bool valid_timing =
        timing_started
        && final_stats.processed_packets > 0
        && last_processing_end_time >= first_valid_receive_time;

    if (valid_timing) {
        elapsed_seconds = std::chrono::duration<double>(
            last_processing_end_time - first_valid_receive_time).count();
    }

    const bool can_report_rates =
        final_stats.processed_packets >= 2 && elapsed_seconds > 0.0;

    std::cout << std::fixed << std::setprecision(6);
    std::cout << "Final statistics:\n";
    if (pipeline_mode) {
        std::cout << "received_valid_packets: "
                  << received_valid_packets << '\n';
        std::cout << "enqueued_packets: " << enqueued_packets << '\n';
        std::cout << "enqueue_operations: " << enqueue_operations << '\n';
        std::cout << "dequeue_operations: " << dequeue_operations << '\n';
        if (enqueue_operations > 0) {
            std::cout << "average_enqueue_batch_size: "
                      << static_cast<double>(enqueued_packets)
                             / static_cast<double>(enqueue_operations)
                      << '\n';
        } else {
            std::cout << "average_enqueue_batch_size: N/A\n";
        }
        if (dequeue_operations > 0) {
            std::cout << "average_dequeue_batch_size: "
                      << static_cast<double>(final_stats.processed_packets)
                             / static_cast<double>(dequeue_operations)
                      << '\n';
        } else {
            std::cout << "average_dequeue_batch_size: N/A\n";
        }
    }
    std::cout << "processed_packets: " << final_stats.processed_packets << '\n';
    std::cout << "processed_payload_bytes: "
              << final_stats.processed_payload_bytes << '\n';
    std::cout << "active elapsed seconds: " << elapsed_seconds << '\n';

    if (can_report_rates) {
        const double packets_per_second =
            static_cast<double>(final_stats.processed_packets)
            / elapsed_seconds;
        const double payload_megabytes_per_second =
            (static_cast<double>(final_stats.processed_payload_bytes)
             / kBytesPerMegabyte)
            / elapsed_seconds;

        std::cout << "packets per second: " << packets_per_second << '\n';
        std::cout << "payload throughput (MB/s): "
                  << payload_megabytes_per_second << '\n';
    } else {
        std::cout << "packets per second: N/A "
                     "(requires at least two processed packets)\n";
        std::cout << "payload throughput (MB/s): N/A "
                     "(requires at least two processed packets)\n";
    }

    std::cout << "received_datagrams: " << received_datagrams << '\n';
    std::cout << "receive_calls: " << receive_calls << '\n';
    std::cout << "successful_receive_calls: "
              << successful_receive_calls << '\n';
    if (successful_receive_calls > 0) {
        std::cout << "average_receive_batch_size: "
                  << static_cast<double>(received_datagrams)
                         / static_cast<double>(successful_receive_calls)
                  << '\n';
    } else {
        std::cout << "average_receive_batch_size: N/A\n";
    }
    std::cout << "payload_capacity_growth_events: "
              << payload_capacity_growth_events << '\n';
    std::cout << "consumer_buffer_capacity_growth_events: "
              << consumer_buffer_capacity_growth_events << '\n';

    if (pipeline_mode) {
        std::cout << "Receiver timing covers the active pipeline interval "
                     "from first valid arrival through final processing, "
                     "not isolated processing CPU time.\n";
    } else {
        std::cout << "Receiver timing covers the active arrival/processing "
                     "interval, not isolated processing CPU time.\n";
    }
}

void report_exception(
    std::string_view context,
    const std::exception_ptr& exception)
{
    if (!exception) {
        return;
    }

    try {
        std::rethrow_exception(exception);
    } catch (const std::exception& error) {
        std::cerr << context << ": " << error.what() << '\n';
    } catch (...) {
        std::cerr << context << ": unknown exception\n";
    }
}

void report_worker_exception(
    std::string_view context,
    std::size_t worker_id,
    const std::exception_ptr& exception)
{
    if (!exception) {
        return;
    }

    try {
        std::rethrow_exception(exception);
    } catch (const std::exception& error) {
        std::cerr << context << " (worker " << worker_id
                  << "): " << error.what() << '\n';
    } catch (...) {
        std::cerr << context << " (worker " << worker_id
                  << "): unknown exception\n";
    }
}

[[nodiscard]] bool join_pipeline_workers(
    std::vector<std::jthread>& workers)
{
    bool all_workers_joined = true;

    for (std::size_t worker_id = 0;
         worker_id < workers.size();
         ++worker_id) {
        try {
            if (workers[worker_id].joinable()) {
                workers[worker_id].join();
            }
        } catch (...) {
            report_worker_exception(
                "Failed to join pipeline worker",
                worker_id,
                std::current_exception());
            all_workers_joined = false;
        }
    }

    return all_workers_joined;
}

[[nodiscard]] bool report_pipeline_worker_failures(
    const std::vector<PipelineWorkerState>& worker_states)
{
    bool found_failure = false;

    for (std::size_t worker_id = 0;
         worker_id < worker_states.size();
         ++worker_id) {
        if (worker_states[worker_id].exception) {
            report_worker_exception(
                "Pipeline worker failure",
                worker_id,
                worker_states[worker_id].exception);
            found_failure = true;
        }
    }

    return found_failure;
}

void print_worker_statistics(
    const std::vector<PipelineWorkerState>& worker_states)
{
    std::cout << "Worker statistics:\n";
    for (std::size_t worker_id = 0;
         worker_id < worker_states.size();
         ++worker_id) {
        const packet::ProcessingStats& stats =
            worker_states[worker_id].processor.stats();
        std::cout << "Worker " << worker_id
                  << ": packets=" << stats.processed_packets
                  << ", payload_bytes="
                  << stats.processed_payload_bytes << '\n';
    }
}

} // namespace

int main(int argc, char* argv[])
{
    ReceiverOptions options;
    if (!parse_options(argc, argv, options)) {
        print_usage(argv[0]);
        return 1;
    }

    const int file_descriptor = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (file_descriptor < 0) {
        ::perror("socket");
        return 1;
    }

    const SocketHandle socket{file_descriptor};

    timeval receive_timeout{};
    receive_timeout.tv_sec = 0;
    receive_timeout.tv_usec = kReceiveTimeoutMicroseconds;

    if (::setsockopt(
            socket.get(),
            SOL_SOCKET,
            SO_RCVTIMEO,
            &receive_timeout,
            sizeof(receive_timeout)) < 0) {
        ::perror("setsockopt SO_RCVTIMEO");
        return 1;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = ::htons(kPort);
    address.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);

    const int bind_result = ::bind(
        socket.get(),
        reinterpret_cast<const sockaddr*>(&address),
        sizeof(address));

    if (bind_result < 0) {
        ::perror("bind");
        return 1;
    }

    struct sigaction signal_action {};
    signal_action.sa_handler = handle_sigint;
    signal_action.sa_flags = 0;

    if (::sigemptyset(&signal_action.sa_mask) < 0) {
        ::perror("sigemptyset");
        return 1;
    }

    if (::sigaction(SIGINT, &signal_action, nullptr) < 0) {
        ::perror("sigaction");
        return 1;
    }

    DatagramBuffer buffer{};
    std::vector<DatagramBuffer> batch_receive_buffers;
    std::vector<iovec> batch_io_vectors;
    std::vector<mmsghdr> batch_messages;
    packet::PacketProcessor single_threaded_processor;
    std::optional<packet::PacketQueue> pipeline_queue;
    std::vector<PipelineWorkerState> pipeline_worker_states;
    std::atomic<bool> worker_failed{false};
    std::vector<std::jthread> pipeline_workers;
    std::vector<packet::Packet> pending_batch;

    if (options.pipeline) {
        std::exception_ptr startup_exception;

        try {
            if (options.io_batch_size > 1) {
                batch_receive_buffers.resize(options.io_batch_size);
                batch_io_vectors.resize(options.io_batch_size);
                batch_messages.resize(options.io_batch_size);

                for (std::size_t index = 0;
                     index < options.io_batch_size;
                     ++index) {
                    batch_io_vectors[index].iov_base =
                        batch_receive_buffers[index].data();
                    batch_io_vectors[index].iov_len =
                        batch_receive_buffers[index].size();

                    batch_messages[index] = {};
                    batch_messages[index].msg_hdr.msg_iov =
                        &batch_io_vectors[index];
                    batch_messages[index].msg_hdr.msg_iovlen = 1;
                }
            }

            pipeline_queue.emplace(
                options.queue_capacity,
                options.queue_notification);
            if (options.batch_size > 1) {
                pending_batch.reserve(options.batch_size);
            }
            pipeline_worker_states.resize(options.worker_count);
            pipeline_workers.reserve(options.worker_count);

            packet::PacketQueue* const queue = &*pipeline_queue;

            for (std::size_t worker_id = 0;
                 worker_id < options.worker_count;
                 ++worker_id) {
                if (worker_failed.load(std::memory_order_acquire)) {
                    break;
                }

                pipeline_workers.emplace_back(
                    [queue,
                     &pipeline_worker_states,
                     &worker_failed,
                     worker_id,
                     quiet = options.quiet,
                     batch_size = options.batch_size,
                     reuse_consumer_buffer =
                         options.reuse_consumer_buffer] {
                        PipelineWorkerState& worker_state =
                            pipeline_worker_states[worker_id];

                        try {
                            std::vector<packet::Packet>
                                reusable_consumer_batch;
                            if (reuse_consumer_buffer) {
                                const std::size_t capacity_before =
                                    reusable_consumer_batch.capacity();
                                reusable_consumer_batch.reserve(batch_size);
                                if (reusable_consumer_batch.capacity()
                                    > capacity_before) {
                                    worker_state
                                        .consumer_buffer_capacity_growth_events
                                        += 1;
                                }
                            }

                            const auto process_packet =
                                [&worker_state, worker_id, quiet](
                                    const packet::Packet& received_packet) {
                                    worker_state.processor.process(
                                        received_packet);
                                    worker_state.last_processing_end_time =
                                        std::chrono::steady_clock::now();

                                    if (!quiet) {
                                        std::osyncstream synchronized_output{
                                            std::cout};
                                        print_processed_packet(
                                            synchronized_output,
                                            received_packet,
                                            kWireHeaderSize
                                                + received_packet.payload_size(),
                                            worker_state.processor.stats(),
                                            worker_id);
                                    }
                                };

                            while (true) {
                                if (batch_size == 1) {
                                    std::optional<packet::Packet>
                                        queued_packet = queue->pop();
                                    if (!queued_packet.has_value()) {
                                        break;
                                    }

                                    ++worker_state.dequeue_operations;
                                    process_packet(*queued_packet);
                                    continue;
                                }

                                if (reuse_consumer_buffer) {
                                    const std::size_t capacity_before =
                                        reusable_consumer_batch.capacity();
                                    const std::size_t removed =
                                        queue->pop_batch_into(
                                            reusable_consumer_batch,
                                            batch_size);
                                    if (reusable_consumer_batch.capacity()
                                        > capacity_before) {
                                        worker_state
                                            .consumer_buffer_capacity_growth_events
                                            += 1;
                                    }
                                    if (removed == 0) {
                                        break;
                                    }

                                    ++worker_state.dequeue_operations;
                                    for (const packet::Packet& queued_packet
                                         : reusable_consumer_batch) {
                                        process_packet(queued_packet);
                                    }
                                    reusable_consumer_batch.clear();
                                    continue;
                                }

                                std::vector<packet::Packet> queued_packets =
                                    queue->pop_batch(batch_size);
                                if (queued_packets.empty()) {
                                    break;
                                }

                                if (queued_packets.capacity() > 0) {
                                    worker_state
                                        .consumer_buffer_capacity_growth_events
                                        += 1;
                                }

                                ++worker_state.dequeue_operations;
                                for (const packet::Packet& queued_packet
                                     : queued_packets) {
                                    process_packet(queued_packet);
                                }
                            }
                        } catch (...) {
                            worker_state.exception =
                                std::current_exception();
                            worker_failed.store(
                                true,
                                std::memory_order_release);

                            try {
                                queue->close();
                            } catch (...) {
                                // Never let an exception escape the worker.
                            }
                        }
                    });
            }
        } catch (...) {
            startup_exception = std::current_exception();
        }

        const bool worker_failed_during_startup =
            worker_failed.load(std::memory_order_acquire);

        if (startup_exception || worker_failed_during_startup) {
            std::exception_ptr startup_cleanup_exception;

            if (pipeline_queue.has_value()) {
                try {
                    pipeline_queue->close();
                } catch (...) {
                    startup_cleanup_exception = std::current_exception();
                }
            }

            const bool all_started_workers_joined =
                join_pipeline_workers(pipeline_workers);

            report_exception(
                "Failed to initialize pipeline workers",
                startup_exception);
            report_exception(
                "Pipeline startup cleanup failure",
                startup_cleanup_exception);

            if (worker_failed_during_startup
                && !startup_exception) {
                std::cerr << "A pipeline worker failed during startup\n";
            }

            if (all_started_workers_joined) {
                static_cast<void>(report_pipeline_worker_failures(
                    pipeline_worker_states));
            } else {
                std::cerr << "Not all started pipeline workers could be "
                             "joined; worker-owned state will not be read\n";
            }

            return 1;
        }
    }

    std::cout << "Listening on 127.0.0.1:" << kPort << "...\n";
    if (options.pipeline) {
        std::cout << "Pipeline mode enabled with "
                  << options.worker_count << " worker(s) and queue capacity "
                  << options.queue_capacity << '\n';
        std::cout << "Pipeline batch size: "
                  << options.batch_size << '\n';
        std::cout << "Pipeline I/O batch size: "
                  << options.io_batch_size << '\n';
        std::cout << "Pipeline queue notification: "
                  << (options.queue_notification
                              == packet::QueueNotificationPolicy::Broadcast
                          ? "broadcast"
                          : "handoff")
                  << '\n';
    }
    std::cout << "Payload buffer reuse: "
              << (options.reuse_payload_buffer ? "enabled" : "disabled")
              << '\n';
    std::cout << "Consumer buffer reuse: "
              << (options.reuse_consumer_buffer ? "enabled" : "disabled")
              << '\n';

    bool timing_started = false;
    std::chrono::steady_clock::time_point first_valid_receive_time{};
    std::chrono::steady_clock::time_point single_last_processing_end_time{};
    std::uint64_t received_valid_packets = 0;
    std::uint64_t enqueued_packets = 0;
    std::uint64_t enqueue_operations = 0;
    std::uint64_t received_datagrams = 0;
    std::uint64_t receive_calls = 0;
    std::uint64_t successful_receive_calls = 0;
    std::uint64_t payload_capacity_growth_events = 0;
    std::optional<packet::Packet> reusable_single_threaded_packet;
    if (options.reuse_payload_buffer) {
        reusable_single_threaded_packet.emplace();
    }
    int exit_status = 0;
    std::exception_ptr producer_exception;
    std::exception_ptr shutdown_exception;
    bool pipeline_workers_joined = !options.pipeline;

    const auto process_datagram =
        [&](const std::uint8_t* datagram_data,
            std::size_t buffer_capacity,
            std::size_t returned_length,
            int message_flags,
            std::chrono::steady_clock::time_point receive_observation_time) {
            if (options.pipeline
                && worker_failed.load(std::memory_order_acquire)) {
                exit_status = 1;
                return false;
            }

            if ((message_flags & MSG_TRUNC) != 0
                || returned_length > buffer_capacity) {
                std::cerr << "Rejected oversized UDP datagram: exceeds the "
                          << kBufferSize << "-byte buffer\n";
                return true;
            }

            const std::span<const std::uint8_t> received_bytes{
                datagram_data,
                returned_length,
            };

            std::optional<packet::Packet> decoded_packet;
            packet::Packet* received_packet = nullptr;

            if (!options.pipeline && options.reuse_payload_buffer) {
                packet::Packet& reusable_packet =
                    *reusable_single_threaded_packet;
                const std::size_t capacity_before =
                    reusable_packet.payload.capacity();
                if (!packet::deserialize_into(
                        received_bytes,
                        reusable_packet)) {
                    std::cerr << "Rejected malformed UDP datagram: "
                                 "packet header is shorter than 12 bytes\n";
                    return true;
                }
                if (reusable_packet.payload.capacity() > capacity_before) {
                    ++payload_capacity_growth_events;
                }
                received_packet = &reusable_packet;
            } else {
                decoded_packet = packet::deserialize(received_bytes);
                if (!decoded_packet.has_value()) {
                    std::cerr << "Rejected malformed UDP datagram: "
                                 "packet header is shorter than 12 bytes\n";
                    return true;
                }
                if (decoded_packet->payload.capacity() > 0) {
                    ++payload_capacity_growth_events;
                }
                received_packet = &*decoded_packet;
            }

            if (!timing_started) {
                first_valid_receive_time = receive_observation_time;
                timing_started = true;
            }

            if (options.pipeline) {
                ++received_valid_packets;
                if (options.batch_size == 1) {
                    const bool was_enqueued = pipeline_queue->push(
                        std::move(*received_packet));
                    if (!was_enqueued) {
                        if (!worker_failed.load(
                                std::memory_order_acquire)) {
                            std::cerr << "PacketQueue closed before Packet "
                                         "could be enqueued\n";
                        }
                        exit_status = 1;
                        return false;
                    }
                    ++enqueued_packets;
                    ++enqueue_operations;
                    return true;
                }

                pending_batch.push_back(std::move(*received_packet));
                if (pending_batch.size() == options.batch_size) {
                    const bool flushed = flush_pending_batch(
                        *pipeline_queue,
                        pending_batch,
                        enqueued_packets,
                        enqueue_operations);
                    if (!flushed) {
                        if (!worker_failed.load(
                                std::memory_order_acquire)) {
                            std::cerr
                                << "PacketQueue closed before pending "
                                   "batch could be enqueued\n";
                        }
                        exit_status = 1;
                        return false;
                    }
                }
                return true;
            }

            single_threaded_processor.process(*received_packet);
            single_last_processing_end_time =
                std::chrono::steady_clock::now();

            if (!options.quiet) {
                print_processed_packet(
                    std::cout,
                    *received_packet,
                    returned_length,
                    single_threaded_processor.stats(),
                    std::nullopt);
            }

            return true;
        };

    try {
        while (true) {
            if (options.pipeline
                && worker_failed.load(std::memory_order_acquire)) {
                exit_status = 1;
                break;
            }

            if (g_shutdown_requested.load(std::memory_order_relaxed)) {
                break;
            }

            iovec single_receive_buffer{};
            msghdr single_message{};
            ssize_t receive_result = -1;

            ++receive_calls;
            if (options.io_batch_size == 1) {
                single_receive_buffer.iov_base = buffer.data();
                single_receive_buffer.iov_len = buffer.size();
                single_message.msg_iov = &single_receive_buffer;
                single_message.msg_iovlen = 1;

                receive_result = ::recvmsg(
                    socket.get(),
                    &single_message,
                    MSG_TRUNC);
            } else {
                for (mmsghdr& batch_message : batch_messages) {
                    batch_message.msg_len = 0;
                    batch_message.msg_hdr.msg_flags = 0;
                }

                receive_result = ::recvmmsg(
                    socket.get(),
                    batch_messages.data(),
                    static_cast<unsigned int>(batch_messages.size()),
                    MSG_WAITFORONE | MSG_TRUNC,
                    nullptr);
            }

            if (receive_result < 0) {
                const int receive_error = errno;

                if (options.pipeline
                    && worker_failed.load(std::memory_order_acquire)) {
                    exit_status = 1;
                    break;
                }

                if (receive_error == EINTR) {
                    if (g_shutdown_requested.load(
                            std::memory_order_relaxed)) {
                        break;
                    }
                    continue;
                }

                if (receive_error == EAGAIN
                    || receive_error == EWOULDBLOCK) {
                    if (g_shutdown_requested.load(
                            std::memory_order_relaxed)) {
                        break;
                    }
                    if (options.pipeline
                        && options.batch_size > 1
                        && !pending_batch.empty()) {
                        const bool flushed = flush_pending_batch(
                            *pipeline_queue,
                            pending_batch,
                            enqueued_packets,
                            enqueue_operations);
                        if (!flushed) {
                            if (!worker_failed.load(
                                    std::memory_order_acquire)) {
                                std::cerr
                                    << "PacketQueue closed before pending "
                                       "batch could be enqueued\n";
                            }
                            exit_status = 1;
                            break;
                        }
                    }
                    continue;
                }

                errno = receive_error;
                ::perror(
                    options.io_batch_size == 1
                        ? "recvmsg"
                        : "recvmmsg");
                exit_status = 1;
                break;
            }

            if (options.io_batch_size > 1 && receive_result == 0) {
                continue;
            }

            const auto receive_observation_time =
                std::chrono::steady_clock::now();

            ++successful_receive_calls;
            const std::size_t returned_message_count =
                options.io_batch_size == 1
                    ? 1
                    : static_cast<std::size_t>(receive_result);
            received_datagrams +=
                static_cast<std::uint64_t>(returned_message_count);

            if (options.io_batch_size > 1
                && returned_message_count > batch_messages.size()) {
                std::cerr << "recvmmsg returned more messages than the "
                             "configured descriptor capacity\n";
                exit_status = 1;
                break;
            }

            if (options.io_batch_size == 1) {
                const bool should_continue = process_datagram(
                    buffer.data(),
                    buffer.size(),
                    static_cast<std::size_t>(receive_result),
                    single_message.msg_flags,
                    receive_observation_time);
                if (!should_continue) {
                    break;
                }
                continue;
            }

            bool should_continue_receiving = true;
            for (std::size_t index = 0;
                 index < returned_message_count;
                 ++index) {
                const bool datagram_processed = process_datagram(
                    batch_receive_buffers[index].data(),
                    batch_receive_buffers[index].size(),
                    static_cast<std::size_t>(batch_messages[index].msg_len),
                    batch_messages[index].msg_hdr.msg_flags,
                    receive_observation_time);
                if (!datagram_processed) {
                    should_continue_receiving = false;
                    break;
                }
            }

            if (!should_continue_receiving) {
                break;
            }
        }
    } catch (...) {
        producer_exception = std::current_exception();
        exit_status = 1;
    }

    if (options.pipeline) {
        const bool worker_failed_before_shutdown =
            worker_failed.load(std::memory_order_acquire);
        if (options.batch_size > 1
            && !pending_batch.empty()
            && exit_status == 0
            && !producer_exception
            && !worker_failed_before_shutdown) {
            try {
                const bool flushed = flush_pending_batch(
                    *pipeline_queue,
                    pending_batch,
                    enqueued_packets,
                    enqueue_operations);
                if (!flushed) {
                    std::cerr << "PacketQueue closed before final pending "
                                 "batch could be enqueued\n";
                    exit_status = 1;
                }
            } catch (...) {
                producer_exception = std::current_exception();
                exit_status = 1;
            }
        }

        try {
            pipeline_queue->close();
        } catch (...) {
            if (!shutdown_exception) {
                shutdown_exception = std::current_exception();
            }
            exit_status = 1;
        }

        pipeline_workers_joined =
            join_pipeline_workers(pipeline_workers);
        if (!pipeline_workers_joined) {
            exit_status = 1;
        }
    }

    report_exception("Producer failure", producer_exception);
    report_exception("Pipeline shutdown failure", shutdown_exception);

    if (!pipeline_workers_joined) {
        std::cerr << "Not all pipeline workers could be joined; "
                     "worker-owned state will not be read\n";
        return 1;
    }

    if (options.pipeline
        && report_pipeline_worker_failures(pipeline_worker_states)) {
        exit_status = 1;
    }

    if (exit_status == 0
        && !receive_accounting_is_consistent(
            received_datagrams,
            receive_calls,
            successful_receive_calls,
            options.io_batch_size)) {
        std::cerr << "Receive accounting inconsistency: "
                  << "received_datagrams=" << received_datagrams
                  << ", receive_calls=" << receive_calls
                  << ", successful_receive_calls="
                  << successful_receive_calls
                  << ", io_batch_size=" << options.io_batch_size << '\n';
        exit_status = 1;
    }

    if (options.pipeline) {
        packet::ProcessingStats final_stats{};
        std::chrono::steady_clock::time_point
            latest_processing_end_time{};
        bool found_processing_completion = false;
        std::uint64_t dequeue_operations = 0;
        std::uint64_t consumer_buffer_capacity_growth_events = 0;

        for (const PipelineWorkerState& worker_state
             : pipeline_worker_states) {
            const packet::ProcessingStats& worker_stats =
                worker_state.processor.stats();
            final_stats.processed_packets +=
                worker_stats.processed_packets;
            final_stats.processed_payload_bytes +=
                worker_stats.processed_payload_bytes;
            dequeue_operations += worker_state.dequeue_operations;
            consumer_buffer_capacity_growth_events +=
                worker_state.consumer_buffer_capacity_growth_events;

            if (worker_stats.processed_packets > 0) {
                if (!found_processing_completion) {
                    latest_processing_end_time =
                        worker_state.last_processing_end_time;
                    found_processing_completion = true;
                } else {
                    latest_processing_end_time = std::max(
                        latest_processing_end_time,
                        worker_state.last_processing_end_time);
                }
            }
        }

        if (exit_status == 0
            && (received_datagrams < received_valid_packets
                || received_valid_packets != enqueued_packets
                || enqueued_packets != final_stats.processed_packets)) {
            std::cerr << "Pipeline accounting inconsistency: "
                      << "received_datagrams=" << received_datagrams
                      << ", received_valid_packets="
                      << received_valid_packets
                      << ", enqueued_packets=" << enqueued_packets
                      << ", processed_packets="
                      << final_stats.processed_packets << '\n';
            exit_status = 1;
        }

        print_final_statistics(
            final_stats,
            timing_started,
            first_valid_receive_time,
            latest_processing_end_time,
            true,
            received_valid_packets,
            enqueued_packets,
            enqueue_operations,
            dequeue_operations,
            received_datagrams,
            receive_calls,
            successful_receive_calls,
            payload_capacity_growth_events,
            consumer_buffer_capacity_growth_events);
        print_worker_statistics(pipeline_worker_states);
    } else {
        if (exit_status == 0
            && single_threaded_processor.stats().processed_packets
                > received_datagrams) {
            std::cerr << "Single-threaded receive accounting inconsistency: "
                      << "received_datagrams=" << received_datagrams
                      << ", processed_packets="
                      << single_threaded_processor.stats().processed_packets
                      << '\n';
            exit_status = 1;
        }

        print_final_statistics(
            single_threaded_processor.stats(),
            timing_started,
            first_valid_receive_time,
            single_last_processing_end_time,
            false,
            0,
            0,
            0,
            0,
            received_datagrams,
            receive_calls,
            successful_receive_calls,
            payload_capacity_growth_events,
            0);
    }

    return exit_status;
}
