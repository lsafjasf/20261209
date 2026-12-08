#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace sq {

using Clock = std::chrono::steady_clock;

template <class T>
class SharedQueue {
    static_assert(std::is_trivially_copyable_v<T>,
                  "SharedQueue stores fixed-size trivially copyable messages");

    struct Slot {
        alignas(64) std::atomic<std::uint64_t> sequence;
        T value;
    };

public:
    explicit SharedQueue(std::size_t requested_capacity = (std::size_t{1} << 16))
        : capacity_(round_up_power_of_two(requested_capacity)),
          mask_(capacity_ - 1),
          slots_(new Slot[capacity_]) {
        for (std::size_t i = 0; i < capacity_; ++i) {
            slots_[i].sequence.store(static_cast<std::uint64_t>(i),
                                     std::memory_order_relaxed);
        }
    }

    ~SharedQueue() = default;

    SharedQueue(const SharedQueue&) = delete;
    SharedQueue& operator=(const SharedQueue&) = delete;
    SharedQueue(SharedQueue&&) = delete;
    SharedQueue& operator=(SharedQueue&&) = delete;

    bool try_push(const T& value) {
        if (!try_push_impl(value)) return false;
        wake_consumers();
        return true;
    }

    bool try_pop(T& value) {
        if (!try_pop_impl(value)) return false;
        wake_producers();
        return true;
    }

    bool push(const T& value);
    bool pop(T& value);
    bool push_for(const T& value, std::chrono::nanoseconds timeout);
    bool pop_for(T& value, std::chrono::nanoseconds timeout);

    void close() {
        closed_.store(true, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lock(producer_mutex_);
            producer_cv_.notify_all();
        }
        {
            std::lock_guard<std::mutex> lock(consumer_mutex_);
            consumer_cv_.notify_all();
        }
    }

    bool is_closed() const noexcept {
        return closed_.load(std::memory_order_acquire);
    }

    std::size_t capacity() const noexcept { return capacity_; }
    std::size_t memory_bytes() const noexcept { return capacity_ * sizeof(Slot); }

private:
    static std::size_t round_up_power_of_two(std::size_t requested) {
        constexpr std::size_t max_power_of_two =
            std::size_t{1} << (sizeof(std::size_t) * 8 - 1);
        if (requested > max_power_of_two) {
            throw std::invalid_argument("SharedQueue capacity is too large");
        }
        std::size_t result = 2;
        while (result < requested) result <<= 1;
        return result;
    }

    bool try_push_impl(const T& value) {
        std::uint64_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        while (true) {
            Slot& slot = slots_[static_cast<std::size_t>(pos) & mask_];
            const std::uint64_t seq = slot.sequence.load(std::memory_order_acquire);
            const std::int64_t distance =
                static_cast<std::int64_t>(seq) - static_cast<std::int64_t>(pos);

            if (distance == 0) {
                if (enqueue_pos_.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_acq_rel,
                        std::memory_order_relaxed)) {
                    slot.value = value;
                    slot.sequence.store(pos + 1, std::memory_order_release);
                    return true;
                }
                continue;
            }

            if (distance < 0) return false;
            pos = enqueue_pos_.load(std::memory_order_relaxed);
        }
    }

    bool try_pop_impl(T& value) {
        std::uint64_t pos = dequeue_pos_.load(std::memory_order_relaxed);
        while (true) {
            Slot& slot = slots_[static_cast<std::size_t>(pos) & mask_];
            const std::uint64_t seq = slot.sequence.load(std::memory_order_acquire);
            const std::int64_t distance =
                static_cast<std::int64_t>(seq) -
                static_cast<std::int64_t>(pos + 1);

            if (distance == 0) {
                if (dequeue_pos_.compare_exchange_weak(
                        pos, pos + 1, std::memory_order_acq_rel,
                        std::memory_order_relaxed)) {
                    value = slot.value;
                    slot.sequence.store(pos + capacity_,
                                        std::memory_order_release);
                    return true;
                }
                continue;
            }

            if (distance < 0) return false;
            pos = dequeue_pos_.load(std::memory_order_relaxed);
        }
    }

    void wake_producers() {
        if (producer_waiters_.load(std::memory_order_relaxed) == 0) return;
        std::lock_guard<std::mutex> lock(producer_mutex_);
        producer_cv_.notify_all();
    }

    void wake_consumers() {
        if (consumer_waiters_.load(std::memory_order_relaxed) == 0) return;
        std::lock_guard<std::mutex> lock(consumer_mutex_);
        consumer_cv_.notify_all();
    }

    const std::size_t capacity_;
    const std::size_t mask_;
    std::unique_ptr<Slot[]> slots_;

    alignas(64) std::atomic<std::uint64_t> enqueue_pos_{0};
    alignas(64) std::atomic<std::uint64_t> dequeue_pos_{0};
    alignas(64) std::atomic<bool> closed_{false};

    std::mutex producer_mutex_;
    std::condition_variable producer_cv_;
    std::atomic<unsigned> producer_waiters_{0};

    std::mutex consumer_mutex_;
    std::condition_variable consumer_cv_;
    std::atomic<unsigned> consumer_waiters_{0};
};

template <class T>
bool SharedQueue<T>::push(const T& value) {
    if (closed_.load(std::memory_order_acquire)) return false;
    if (try_push_impl(value)) {
        wake_consumers();
        return true;
    }

    std::unique_lock<std::mutex> lock(producer_mutex_);
    while (true) {
        if (closed_.load(std::memory_order_acquire)) return false;
        if (try_push_impl(value)) {
            lock.unlock();
            wake_consumers();
            return true;
        }

        producer_waiters_.fetch_add(1, std::memory_order_relaxed);
        producer_cv_.wait(lock);
        producer_waiters_.fetch_sub(1, std::memory_order_relaxed);
    }
}

template <class T>
bool SharedQueue<T>::pop(T& value) {
    if (try_pop_impl(value)) {
        wake_producers();
        return true;
    }

    std::unique_lock<std::mutex> lock(consumer_mutex_);
    while (true) {
        if (try_pop_impl(value)) {
            lock.unlock();
            wake_producers();
            return true;
        }
        if (closed_.load(std::memory_order_acquire)) return false;

        consumer_waiters_.fetch_add(1, std::memory_order_relaxed);
        consumer_cv_.wait(lock);
        consumer_waiters_.fetch_sub(1, std::memory_order_relaxed);
    }
}

template <class T>
bool SharedQueue<T>::push_for(const T& value, std::chrono::nanoseconds timeout) {
    if (closed_.load(std::memory_order_acquire)) return false;
    if (try_push_impl(value)) {
        wake_consumers();
        return true;
    }

    const auto deadline = Clock::now() + timeout;
    std::unique_lock<std::mutex> lock(producer_mutex_);
    while (true) {
        if (closed_.load(std::memory_order_acquire)) return false;
        if (try_push_impl(value)) {
            lock.unlock();
            wake_consumers();
            return true;
        }

        producer_waiters_.fetch_add(1, std::memory_order_relaxed);
        const auto status = producer_cv_.wait_until(lock, deadline);
        producer_waiters_.fetch_sub(1, std::memory_order_relaxed);

        if (status == std::cv_status::timeout) {
            if (closed_.load(std::memory_order_acquire)) return false;
            if (try_push_impl(value)) {
                lock.unlock();
                wake_consumers();
                return true;
            }
            return false;
        }
    }
}

template <class T>
bool SharedQueue<T>::pop_for(T& value, std::chrono::nanoseconds timeout) {
    if (try_pop_impl(value)) {
        wake_producers();
        return true;
    }

    const auto deadline = Clock::now() + timeout;
    std::unique_lock<std::mutex> lock(consumer_mutex_);
    while (true) {
        if (try_pop_impl(value)) {
            lock.unlock();
            wake_producers();
            return true;
        }
        if (closed_.load(std::memory_order_acquire)) return false;

        consumer_waiters_.fetch_add(1, std::memory_order_relaxed);
        const auto status = consumer_cv_.wait_until(lock, deadline);
        consumer_waiters_.fetch_sub(1, std::memory_order_relaxed);

        if (status == std::cv_status::timeout) {
            if (try_pop_impl(value)) {
                lock.unlock();
                wake_producers();
                return true;
            }
            return false;
        }
    }
}

}  // namespace sq
