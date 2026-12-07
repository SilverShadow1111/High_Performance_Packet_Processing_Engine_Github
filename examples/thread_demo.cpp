#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <numeric>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

namespace {

constexpr std::uint64_t kDefaultThreadCount = 4;
constexpr std::uint64_t kDefaultIterationsPerThread = 1'000'000;
constexpr std::uint64_t kMaximumThreadCount = 256;

struct ExperimentResult {
    std::string_view name;
    std::uint64_t expected_count;
    std::uint64_t actual_count;
    double elapsed_seconds;

    [[nodiscard]] bool passed() const noexcept
    {
        return actual_count == expected_count;
    }
};

using ExperimentFunction = std::uint64_t (*)(std::size_t, std::uint64_t);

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
              << " [thread_count] [iterations_per_thread]\n";
}

void lifecycle_worker(bool* executed)
{
    *executed = true;
}

void demonstrate_thread_lifecycle()
{
    std::cout << "Thread lifecycle demonstration:\n";

    bool basic_thread_executed = false;
    // std::thread must be joined explicitly before its destructor runs.
    std::thread basic_thread{lifecycle_worker, &basic_thread_executed};
    basic_thread.join();
    std::cout << "std::thread worker executed: "
              << (basic_thread_executed ? "yes" : "no") << '\n';
    std::cout << "std::thread joined explicitly\n";

    bool scoped_thread_executed = false;
    {
        // std::jthread follows RAII: its destructor requests stop and joins.
        std::jthread scoped_thread{lifecycle_worker, &scoped_thread_executed};
        std::cout << "leaving std::jthread scope; destructor will join\n";
    }

    std::cout << "std::jthread worker executed: "
              << (scoped_thread_executed ? "yes" : "no") << '\n';
    std::cout << "std::jthread scope completed\n\n";
}

[[nodiscard]] std::uint64_t run_single_threaded_counter(
    std::size_t thread_count,
    std::uint64_t iterations_per_thread)
{
    std::uint64_t counter = 0;

    for (std::size_t logical_worker = 0;
         logical_worker < thread_count;
         ++logical_worker) {
        for (std::uint64_t iteration = 0;
             iteration < iterations_per_thread;
             ++iteration) {
            ++counter;
        }
    }

    return counter;
}

[[nodiscard]] std::uint64_t run_mutex_counter(
    std::size_t thread_count,
    std::uint64_t iterations_per_thread)
{
    std::uint64_t counter = 0;
    std::mutex counter_mutex;

    {
        std::vector<std::jthread> workers;
        workers.reserve(thread_count);

        for (std::size_t worker_index = 0;
             worker_index < thread_count;
             ++worker_index) {
            workers.emplace_back(
                [&counter, &counter_mutex, iterations_per_thread] {
                    for (std::uint64_t iteration = 0;
                         iteration < iterations_per_thread;
                         ++iteration) {
                        const std::lock_guard<std::mutex> lock{counter_mutex};
                        ++counter;
                    }
                });
        }
    } // Every jthread is joined before counter and counter_mutex are read.

    return counter;
}

[[nodiscard]] std::uint64_t run_atomic_counter(
    std::size_t thread_count,
    std::uint64_t iterations_per_thread)
{
    std::atomic<std::uint64_t> counter{0};

    {
        std::vector<std::jthread> workers;
        workers.reserve(thread_count);

        for (std::size_t worker_index = 0;
             worker_index < thread_count;
             ++worker_index) {
            workers.emplace_back([&counter, iterations_per_thread] {
                for (std::uint64_t iteration = 0;
                     iteration < iterations_per_thread;
                     ++iteration) {
                    counter.fetch_add(1);
                }
            });
        }
    } // Joining synchronizes completion before the final load.

    return counter.load();
}

[[nodiscard]] std::uint64_t run_per_thread_local_counters(
    std::size_t thread_count,
    std::uint64_t iterations_per_thread)
{
    std::vector<std::uint64_t> results(thread_count, 0);

    {
        std::vector<std::jthread> workers;
        workers.reserve(thread_count);

        for (std::size_t worker_index = 0;
             worker_index < thread_count;
             ++worker_index) {
            workers.emplace_back(
                [worker_index, iterations_per_thread, &results] {
                    std::uint64_t local_counter = 0;

                    for (std::uint64_t iteration = 0;
                         iteration < iterations_per_thread;
                         ++iteration) {
                        ++local_counter;
                    }

                    results[worker_index] = local_counter;
                });
        }
    } // Workers finish before the main thread aggregates results.

    return std::accumulate(
        results.begin(),
        results.end(),
        std::uint64_t{0});
}

// An experiment that increments one ordinary shared counter without a mutex or
// atomic would contain a data race. In C++, that is undefined behavior rather
// than a valid counter strategy, so this program intentionally does not run it.

[[nodiscard]] ExperimentResult measure_experiment(
    std::string_view name,
    std::uint64_t expected_count,
    std::size_t thread_count,
    std::uint64_t iterations_per_thread,
    ExperimentFunction experiment)
{
    const auto start_time = std::chrono::steady_clock::now();
    const std::uint64_t actual_count =
        experiment(thread_count, iterations_per_thread);
    const auto end_time = std::chrono::steady_clock::now();

    return {
        name,
        expected_count,
        actual_count,
        std::chrono::duration<double>(end_time - start_time).count(),
    };
}

void print_result(const ExperimentResult& result)
{
    std::cout << "Experiment: " << result.name << '\n';
    std::cout << "Expected final count: " << result.expected_count << '\n';
    std::cout << "Actual final count: " << result.actual_count << '\n';
    std::cout << "Elapsed seconds: " << result.elapsed_seconds << '\n';
    std::cout << "Result: " << (result.passed() ? "PASS" : "FAIL")
              << "\n\n";
}

} // namespace

int main(int argc, char* argv[])
{
    if (argc > 3) {
        print_usage(argv[0]);
        return 1;
    }

    std::uint64_t requested_thread_count = kDefaultThreadCount;
    if (argc >= 2
        && (!parse_unsigned(argv[1], requested_thread_count)
            || requested_thread_count == 0
            || requested_thread_count > kMaximumThreadCount)) {
        std::cerr << "thread_count must be an integer from 1 to "
                  << kMaximumThreadCount << '\n';
        print_usage(argv[0]);
        return 1;
    }

    std::uint64_t iterations_per_thread = kDefaultIterationsPerThread;
    if (argc == 3
        && (!parse_unsigned(argv[2], iterations_per_thread)
            || iterations_per_thread == 0)) {
        std::cerr << "iterations_per_thread must be a positive integer\n";
        print_usage(argv[0]);
        return 1;
    }

    if (iterations_per_thread
        > std::numeric_limits<std::uint64_t>::max()
            / requested_thread_count) {
        std::cerr << "thread_count * iterations_per_thread overflows uint64_t\n";
        return 1;
    }

    const std::uint64_t expected_count =
        requested_thread_count * iterations_per_thread;
    const std::size_t thread_count =
        static_cast<std::size_t>(requested_thread_count);

    std::cout << std::fixed << std::setprecision(6);
    std::cout << "thread_count: " << requested_thread_count << '\n';
    std::cout << "iterations_per_thread: " << iterations_per_thread << '\n';
    std::cout << "logical total increments: " << expected_count << "\n\n";

    try {
        demonstrate_thread_lifecycle();

        const std::array<ExperimentResult, 4> results{
            measure_experiment(
                "A: single-threaded counter",
                expected_count,
                thread_count,
                iterations_per_thread,
                run_single_threaded_counter),
            measure_experiment(
                "B: mutex-protected shared counter",
                expected_count,
                thread_count,
                iterations_per_thread,
                run_mutex_counter),
            measure_experiment(
                "C: atomic shared counter",
                expected_count,
                thread_count,
                iterations_per_thread,
                run_atomic_counter),
            measure_experiment(
                "D: per-thread local counters",
                expected_count,
                thread_count,
                iterations_per_thread,
                run_per_thread_local_counters),
        };

        for (const ExperimentResult& result : results) {
            print_result(result);
        }

        const bool all_passed = std::all_of(
            results.begin(),
            results.end(),
            [](const ExperimentResult& result) { return result.passed(); });

        return all_passed ? 0 : 1;
    } catch (const std::exception& error) {
        std::cerr << "Thread experiment failed: " << error.what() << '\n';
        return 1;
    }
}
