#include "packet/packet_queue.hpp"

#include <algorithm>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace packet {

static_assert(
    std::is_nothrow_move_constructible_v<Packet>,
    "PacketQueue batch removal requires Packet to be nothrow move-constructible");

PacketQueue::PacketQueue(
    std::size_t capacity,
    QueueNotificationPolicy policy)
    : capacity_{capacity},
      notification_policy_{policy}
{
    if (capacity_ == 0) {
        throw std::invalid_argument{"PacketQueue capacity must be positive"};
    }
}

void PacketQueue::wait_for_not_empty(
    std::unique_lock<std::mutex>& lock)
{
    const auto ready = [this] {
        return closed_ || !queue_.empty();
    };

    if (notification_policy_ == QueueNotificationPolicy::Broadcast) {
        not_empty_.wait(lock, ready);
        return;
    }

    // Handoff tracks only threads that really need to block. The predicate
    // overload keeps the counter registered across spurious wakeups.
    if (ready()) {
        return;
    }

    ++waiting_consumers_;
    try {
        not_empty_.wait(lock, ready);
    } catch (...) {
        --waiting_consumers_;
        handoff_satisfied_waiters_after_exception(lock);
        throw;
    }
    --waiting_consumers_;
}

void PacketQueue::wait_for_not_full(
    std::unique_lock<std::mutex>& lock)
{
    const auto ready = [this] {
        return closed_ || queue_.size() < capacity_;
    };

    if (notification_policy_ == QueueNotificationPolicy::Broadcast) {
        not_full_.wait(lock, ready);
        return;
    }

    if (ready()) {
        return;
    }

    ++waiting_producers_;
    try {
        not_full_.wait(lock, ready);
    } catch (...) {
        --waiting_producers_;
        handoff_satisfied_waiters_after_exception(lock);
        throw;
    }
    --waiting_producers_;
}

void PacketQueue::handoff_after_insertion(
    std::unique_lock<std::mutex>& lock)
{
    const bool notify_consumer = waiting_consumers_ > 0;
    const bool notify_producer = queue_.size() < capacity_
        && waiting_producers_ > 0;

    lock.unlock();
    if (notify_consumer) {
        not_empty_.notify_one();
    }
    if (notify_producer) {
        not_full_.notify_one();
    }
}

void PacketQueue::handoff_after_removal(
    std::unique_lock<std::mutex>& lock)
{
    const bool notify_producer = waiting_producers_ > 0;
    const bool notify_consumer = !queue_.empty()
        && waiting_consumers_ > 0;

    lock.unlock();
    if (notify_producer) {
        not_full_.notify_one();
    }
    if (notify_consumer) {
        not_empty_.notify_one();
    }
}

void PacketQueue::handoff_satisfied_waiters_after_exception(
    std::unique_lock<std::mutex>& lock)
{
    const bool notify_consumer = waiting_consumers_ > 0
        && (closed_ || !queue_.empty());
    const bool notify_producer = waiting_producers_ > 0
        && (closed_ || queue_.size() < capacity_);

    lock.unlock();
    if (notify_consumer) {
        not_empty_.notify_one();
    }
    if (notify_producer) {
        not_full_.notify_one();
    }
}

bool PacketQueue::push(Packet packet)
{
    std::unique_lock<std::mutex> lock{mutex_};
    wait_for_not_full(lock);

    if (closed_) {
        return false;
    }

    try {
        queue_.push(std::move(packet));
    } catch (...) {
        if (notification_policy_ == QueueNotificationPolicy::Handoff) {
            handoff_satisfied_waiters_after_exception(lock);
        }
        throw;
    }

    if (notification_policy_ == QueueNotificationPolicy::Broadcast) {
        lock.unlock();
        not_empty_.notify_one();
        return true;
    }

    // A producer handoff preserves progress when an earlier removal made more
    // than one slot available.
    handoff_after_insertion(lock);
    return true;
}

std::optional<Packet> PacketQueue::pop()
{
    std::unique_lock<std::mutex> lock{mutex_};
    wait_for_not_empty(lock);

    if (queue_.empty()) {
        return std::nullopt;
    }

    Packet packet = std::move(queue_.front());
    queue_.pop();

    if (notification_policy_ == QueueNotificationPolicy::Broadcast) {
        lock.unlock();
        not_full_.notify_one();
        return packet;
    }

    handoff_after_removal(lock);
    return packet;
}

std::size_t PacketQueue::push_batch(std::span<Packet> packets)
{
    if (packets.empty()) {
        return 0;
    }

    std::unique_lock<std::mutex> lock{mutex_};
    wait_for_not_full(lock);

    if (closed_) {
        return 0;
    }

    const std::size_t available = capacity_ - queue_.size();
    const std::size_t insertion_count =
        std::min(available, packets.size());
    std::size_t inserted = 0;

    try {
        for (; inserted < insertion_count; ++inserted) {
            queue_.push(std::move(packets[inserted]));
        }
    } catch (...) {
        if (notification_policy_ == QueueNotificationPolicy::Broadcast) {
            lock.unlock();
            if (inserted > 0) {
                not_empty_.notify_all();
            }
        } else {
            // A successfully inserted prefix remains available. Continue the
            // consumer/producer handoff before propagating the allocation
            // failure; the caller must not retry moved-from prefix elements.
            handoff_satisfied_waiters_after_exception(lock);
        }
        throw;
    }

    if (notification_policy_ == QueueNotificationPolicy::Broadcast) {
        lock.unlock();
        not_empty_.notify_all();
        return inserted;
    }

    handoff_after_insertion(lock);
    return inserted;
}

std::vector<Packet> PacketQueue::pop_batch(std::size_t max_count)
{
    if (max_count == 0) {
        throw std::invalid_argument{"pop_batch max_count must be positive"};
    }

    std::unique_lock<std::mutex> lock{mutex_};
    wait_for_not_empty(lock);

    if (queue_.empty()) {
        return {};
    }

    const std::size_t removal_count =
        std::min(max_count, queue_.size());
    std::vector<Packet> packets;
    try {
        packets.reserve(removal_count);
    } catch (...) {
        if (notification_policy_ == QueueNotificationPolicy::Handoff) {
            handoff_satisfied_waiters_after_exception(lock);
        }
        throw;
    }

    for (std::size_t index = 0; index < removal_count; ++index) {
        packets.push_back(std::move(queue_.front()));
        queue_.pop();
    }

    if (notification_policy_ == QueueNotificationPolicy::Broadcast) {
        lock.unlock();
        not_full_.notify_all();
        return packets;
    }

    handoff_after_removal(lock);
    return packets;
}

std::size_t PacketQueue::pop_batch_into(
    std::vector<Packet>& output,
    std::size_t max_count)
{
    if (max_count == 0) {
        throw std::invalid_argument{
            "pop_batch_into max_count must be positive"};
    }

    output.clear();
    try {
        if (output.capacity() < max_count) {
            output.reserve(max_count);
        }
    } catch (...) {
        if (notification_policy_ == QueueNotificationPolicy::Handoff) {
            std::unique_lock<std::mutex> lock{mutex_};
            handoff_satisfied_waiters_after_exception(lock);
        }
        throw;
    }

    std::unique_lock<std::mutex> lock{mutex_};
    wait_for_not_empty(lock);

    if (queue_.empty()) {
        return 0;
    }

    const std::size_t removal_count =
        std::min(max_count, queue_.size());
    for (std::size_t index = 0; index < removal_count; ++index) {
        output.push_back(std::move(queue_.front()));
        queue_.pop();
    }

    if (notification_policy_ == QueueNotificationPolicy::Broadcast) {
        lock.unlock();
        not_full_.notify_all();
        return output.size();
    }

    handoff_after_removal(lock);
    return output.size();
}

void PacketQueue::close()
{
    {
        const std::lock_guard<std::mutex> lock{mutex_};
        closed_ = true;
    }

    not_empty_.notify_all();
    not_full_.notify_all();
}

std::size_t PacketQueue::size() const
{
    const std::lock_guard<std::mutex> lock{mutex_};
    return queue_.size();
}

bool PacketQueue::empty() const
{
    const std::lock_guard<std::mutex> lock{mutex_};
    return queue_.empty();
}

bool PacketQueue::is_closed() const
{
    const std::lock_guard<std::mutex> lock{mutex_};
    return closed_;
}

std::size_t PacketQueue::capacity() const noexcept
{
    return capacity_;
}

} // namespace packet
