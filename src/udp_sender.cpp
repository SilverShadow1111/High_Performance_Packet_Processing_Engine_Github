#include "packet/serialization.hpp"

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <iomanip>
#include <iostream>
#include <string_view>
#include <system_error>
#include <vector>

namespace {

constexpr char kDestinationIp[] = "127.0.0.1";
constexpr std::uint16_t kDestinationPort = 9000;
constexpr std::uint64_t kMaximumPayloadSize = 2036;
constexpr double kBytesPerMegabyte = 1'000'000.0;

[[nodiscard]] bool parse_unsigned(
    std::string_view text,
    std::uint64_t& value)
{
    if (text.empty()) {
        return false;
    }

    const char* const begin = text.data();
    const char* const end = begin + text.size();
    const auto result = std::from_chars(begin, end, value);

    return result.ec == std::errc{} && result.ptr == end;
}

void print_usage(const char* program_name)
{
    std::cerr << "Usage: " << program_name
              << " [packet_count] [payload_size]\n";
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

} // namespace

int main(int argc, char* argv[])
{
    if (argc > 3) {
        print_usage(argv[0]);
        return 1;
    }

    std::uint64_t packet_count = 1;
    if (argc >= 2
        && (!parse_unsigned(argv[1], packet_count) || packet_count == 0)) {
        std::cerr << "packet_count must be a positive integer\n";
        print_usage(argv[0]);
        return 1;
    }

    std::uint64_t requested_payload_size = 0;
    if (argc == 3
        && (!parse_unsigned(argv[2], requested_payload_size)
            || requested_payload_size > kMaximumPayloadSize)) {
        std::cerr << "payload_size must be an integer from 0 to "
                  << kMaximumPayloadSize << '\n';
        print_usage(argv[0]);
        return 1;
    }

    const int file_descriptor = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (file_descriptor < 0) {
        ::perror("socket");
        return 1;
    }

    const SocketHandle socket{file_descriptor};

    sockaddr_in destination{};
    destination.sin_family = AF_INET;
    destination.sin_port = ::htons(kDestinationPort);

    const int conversion_result = ::inet_pton(
        AF_INET,
        kDestinationIp,
        &destination.sin_addr);

    if (conversion_result == 0) {
        std::cerr << "inet_pton: invalid IPv4 address\n";
        return 1;
    }

    if (conversion_result < 0) {
        ::perror("inet_pton");
        return 1;
    }

    packet::Packet outgoing_packet;
    outgoing_packet.flow_id = 42;
    outgoing_packet.timestamp_ns = 123456789;
    
    if (argc < 3) {
        outgoing_packet.payload = {'H', 'e', 'l', 'l', 'o'};
    } else {
        outgoing_packet.payload.resize(
            static_cast<std::size_t>(requested_payload_size));

        for (std::size_t index = 0;
             index < outgoing_packet.payload.size();
             ++index) {
            outgoing_packet.payload[index] =
                static_cast<std::uint8_t>(index % 256U);
        }
    }

    std::uint64_t submitted_packet_count = 0;
    std::uint64_t submitted_byte_count = 0;
    bool submission_failed = false;

    const auto start_time = std::chrono::steady_clock::now();

    for (std::uint64_t packet_index = 0;
         packet_index < packet_count;
         ++packet_index) {
        const std::vector<std::uint8_t> bytes =
            packet::serialize(outgoing_packet);

        const ssize_t sent_byte_count = ::sendto(
            socket.get(),
            bytes.data(),
            bytes.size(),
            0,
            reinterpret_cast<const sockaddr*>(&destination),
            sizeof(destination));

        if (sent_byte_count < 0) {
            ::perror("sendto");
            submission_failed = true;
            break;
        }

        if (static_cast<std::size_t>(sent_byte_count) != bytes.size()) {
            std::cerr << "sendto: incomplete UDP datagram submission\n";
            submission_failed = true;
            break;
        }

        ++submitted_packet_count;
        submitted_byte_count += static_cast<std::uint64_t>(sent_byte_count);
    }

    const auto end_time = std::chrono::steady_clock::now();
    const double elapsed_seconds =
        std::chrono::duration<double>(end_time - start_time).count();
    
    double packets_per_second = 0.0;
    double megabytes_per_second = 0.0;
    if (elapsed_seconds > 0.0) {
        packets_per_second =
            static_cast<double>(submitted_packet_count) / elapsed_seconds;
        megabytes_per_second =
            (static_cast<double>(submitted_byte_count) / kBytesPerMegabyte)
            / elapsed_seconds;
    }

    std::cout << std::fixed << std::setprecision(6);
    std::cout << "Successfully submitted packets: "
              << submitted_packet_count << '\n';
    std::cout << "Total submitted serialized bytes: "
              << submitted_byte_count << '\n';
    std::cout << "Elapsed seconds: " << elapsed_seconds << '\n';
    std::cout << "Packets per second: " << packets_per_second << '\n';
    std::cout << "Serialized throughput (MB/s): "
              << megabytes_per_second << '\n';
    std::cout << "UDP submission does not guarantee receiver delivery.\n";

    return submission_failed ? 1 : 0;
}
