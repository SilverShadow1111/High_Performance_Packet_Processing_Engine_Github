#pragma once

#include "packet/packet.hpp"

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <optional>
#include <queue>
#include <span>
#include <vector>

namespace packet {

// Broadcast preserves the original batch notification behavior. Handoff
// tracks threads that enter predicate waits and continues progress with
// notify_one(). Neither policy promises fairness or starvation freedom.
enum class QueueNotificationPolicy {
    Broadcast,
    Handoff,
};

// A bounded, blocking, multi-producer/multi-consumer FIFO queue.
// close() prevents new insertions, wakes waiters, and allows queued Packets to
// be drained. The queue must outlive every thread that accesses it; close()
// changes queue state but does not join any external thread.
class PacketQueue {
public:
    explicit PacketQueue(
        std::size_t capacity,
        QueueNotificationPolicy policy =
            QueueNotificationPolicy::Broadcast);

    PacketQueue(const PacketQueue&) = delete;
    PacketQueue& operator=(const PacketQueue&) = delete;

    // A successful call transfers the function parameter into the queue.
    // Passing std::move(packet) may move from the caller before this function
    // discovers that the queue is closed and returns false.
    [[nodiscard]] bool push(Packet packet);

    // A closed queue can still be drained. nullopt means closed and empty.
    [[nodiscard]] std::optional<Packet> pop();

    // Inserts as much of the prefix as currently fits after waiting for at
    // least one slot. Callers retrying a partial insertion must advance their
    // span by the returned count. This operation is not all-or-nothing. If an
    // allocation throws after a partial insertion, those Packets remain in
    // the queue and waiting consumers are notified; callers must not blindly
    // retry the original span.
    [[nodiscard]] std::size_t push_batch(std::span<Packet> packets);

    // Removes up to max_count currently available Packets without waiting for
    // a full batch. An empty result means that the queue is closed and empty.
    [[nodiscard]] std::vector<Packet> pop_batch(std::size_t max_count);

    // Overwrites caller-owned output with up to max_count currently available
    // Packets. output retains its capacity for later calls and must be
    // exclusively accessed by the caller while this operation is in progress.
    // max_count must be positive. A zero return means that the queue is closed
    // and empty.
    [[nodiscard]] std::size_t pop_batch_into(
        std::vector<Packet>& output,
        std::size_t max_count);

    void close();

    // These query results are snapshots. They must not be used to perform a
    // separate check-then-push or check-then-pop operation.
    [[nodiscard]] std::size_t size() const;
    [[nodiscard]] bool empty() const;
    [[nodiscard]] bool is_closed() const;

    [[nodiscard]] std::size_t capacity() const noexcept;

private:
    void wait_for_not_empty(std::unique_lock<std::mutex>& lock);
    void wait_for_not_full(std::unique_lock<std::mutex>& lock);
    void handoff_after_insertion(std::unique_lock<std::mutex>& lock);
    void handoff_after_removal(std::unique_lock<std::mutex>& lock);

    // Continues a Handoff notification chain if an operation cannot complete.
    // The caller holds lock; this helper decides under the mutex, then unlocks
    // before notifying and returning to the exceptional path.
    void handoff_satisfied_waiters_after_exception(
        std::unique_lock<std::mutex>& lock);

    const std::size_t capacity_;
    const QueueNotificationPolicy notification_policy_;
    std::queue<Packet> queue_;
    mutable std::mutex mutex_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    bool closed_{false};
    // These counters are used only by Handoff waits and are protected by
    // mutex_. They count threads currently inside a predicate wait.
    std::size_t waiting_consumers_{0};
    std::size_t waiting_producers_{0};
};

} // namespace packet
