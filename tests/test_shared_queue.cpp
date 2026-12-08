#include "../include/shared_queue.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {

int g_failures = 0;
int g_checks = 0;
bool g_stress = false;

#define CHECK(condition)                                                     \
    do {                                                                     \
        ++g_checks;                                                          \
        if (!(condition)) {                                                  \
            ++g_failures;                                                    \
            std::cerr << "CHECK failed: " << #condition << " at "            \
                      << __FILE__ << ':' << __LINE__ << '\n';                \
        }                                                                    \
    } while (false)

struct Payload {
    std::uint64_t id = 0;
    std::uint64_t producer = 0;
    std::uint64_t sequence = 0;
    std::uint64_t value = 0;
    std::uint8_t bytes[48]{};
};

std::uint64_t mix(std::uint64_t seed, std::uint64_t index) {
    std::uint64_t x = seed + index * 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

Payload make_payload(std::uint64_t id, unsigned producer, std::uint64_t sequence) {
    Payload message;
    message.id = id;
    message.producer = producer;
    message.sequence = sequence;
    message.value = mix(id, sequence);
    for (std::size_t i = 0; i < sizeof(message.bytes); ++i) {
        message.bytes[i] = static_cast<std::uint8_t>(mix(id, i) & 0xffU);
    }
    return message;
}

bool verify_payload(const Payload& message) {
    if (message.value != mix(message.id, message.sequence)) return false;
    for (std::size_t i = 0; i < sizeof(message.bytes); ++i) {
        if (message.bytes[i] != static_cast<std::uint8_t>(mix(message.id, i) & 0xffU)) {
            return false;
        }
    }
    return true;
}

void test_single_thread_reuse() {
    sq::SharedQueue<std::uint64_t> queue(4);
    CHECK(queue.capacity() == 4);
    for (std::uint64_t cycle = 0; cycle < 20000; ++cycle) {
        for (std::uint64_t i = 0; i < 4; ++i) {
            CHECK(queue.try_push(cycle * 4 + i));
        }
        for (std::uint64_t i = 0; i < 4; ++i) {
            std::uint64_t value = 0;
            CHECK(queue.try_pop(value));
            CHECK(value == cycle * 4 + i);
        }
    }
    std::uint64_t value = 999;
    CHECK(!queue.try_pop(value));
    CHECK(value == 999);
}

void test_try_full_and_reuse() {
    sq::SharedQueue<Payload> queue(2);
    Payload first = make_payload(1, 0, 0);
    Payload second = make_payload(2, 0, 1);
    CHECK(queue.try_push(first));
    CHECK(queue.try_push(second));
    Payload extra = make_payload(3, 0, 2);
    CHECK(!queue.try_push(extra));

    Payload out;
    CHECK(queue.try_pop(out));
    CHECK(out.id == 1 && verify_payload(out));
    CHECK(queue.try_push(extra));
    CHECK(queue.try_pop(out));
    CHECK(out.id == 2);
    CHECK(queue.try_pop(out));
    CHECK(out.id == 3 && verify_payload(out));
    CHECK(!queue.try_pop(out));
}

void test_many_producers_one_consumer(unsigned producer_count,
                                      std::uint64_t per_producer) {
    const std::uint64_t total = producer_count * per_producer;
    sq::SharedQueue<Payload> queue(64);
    std::vector<std::uint32_t> seen(static_cast<std::size_t>(total), 0);
    std::atomic<unsigned> ready{0};
    std::atomic<bool> start{false};
    std::atomic<unsigned> corrupt{0};

    std::thread consumer([&] {
        Payload message;
        for (std::uint64_t i = 0; i < total; ++i) {
            CHECK(queue.pop(message));
            if (!verify_payload(message) || message.id >= total) {
                corrupt.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            const std::size_t index = static_cast<std::size_t>(message.id);
            if (seen[index]++ != 0) {
                corrupt.fetch_add(1, std::memory_order_relaxed);
            }
        }
    });

    std::vector<std::thread> producers;
    producers.reserve(producer_count);
    for (unsigned producer = 0; producer < producer_count; ++producer) {
        producers.emplace_back([&, producer] {
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (std::uint64_t sequence = 0; sequence < per_producer; ++sequence) {
                const std::uint64_t id =
                    static_cast<std::uint64_t>(producer) * per_producer + sequence;
                queue.push(make_payload(id, producer, sequence));
            }
        });
    }

    while (ready.load(std::memory_order_acquire) != producer_count) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (std::thread& producer : producers) producer.join();
    consumer.join();

    CHECK(corrupt.load() == 0);
    for (std::uint32_t count : seen) CHECK(count == 1);
}

void test_many_producers_many_consumers(unsigned producer_count,
                                        unsigned consumer_count,
                                        std::uint64_t per_producer) {
    const std::uint64_t total = producer_count * per_producer;
    sq::SharedQueue<Payload> queue(128);
    std::vector<std::atomic<std::uint32_t>> seen(static_cast<std::size_t>(total));
    for (auto& count : seen) count.store(0, std::memory_order_relaxed);

    std::atomic<unsigned> ready_producers{0};
    std::atomic<unsigned> ready_consumers{0};
    std::atomic<bool> start{false};
    std::atomic<unsigned> corrupt{0};
    std::atomic<std::uint64_t> received{0};

    std::vector<std::thread> consumers;
    consumers.reserve(consumer_count);
    for (unsigned consumer = 0; consumer < consumer_count; ++consumer) {
        consumers.emplace_back([&] {
            ready_consumers.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            Payload message;
            while (queue.pop(message)) {
                if (!verify_payload(message) || message.id >= total) {
                    corrupt.fetch_add(1, std::memory_order_relaxed);
                } else {
                    if (seen[static_cast<std::size_t>(message.id)]
                            .fetch_add(1, std::memory_order_relaxed) != 0) {
                        corrupt.fetch_add(1, std::memory_order_relaxed);
                    }
                }
                if (received.fetch_add(1, std::memory_order_acq_rel) + 1 == total) {
                    queue.close();
                    break;
                }
            }
        });
    }

    std::vector<std::thread> producers;
    producers.reserve(producer_count);
    for (unsigned producer = 0; producer < producer_count; ++producer) {
        producers.emplace_back([&, producer] {
            ready_producers.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (std::uint64_t sequence = 0; sequence < per_producer; ++sequence) {
                const std::uint64_t id =
                    static_cast<std::uint64_t>(producer) * per_producer + sequence;
                queue.push(make_payload(id, producer, sequence));
            }
        });
    }

    while (ready_consumers.load(std::memory_order_acquire) != consumer_count ||
           ready_producers.load(std::memory_order_acquire) != producer_count) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (std::thread& producer : producers) producer.join();
    for (std::thread& consumer : consumers) consumer.join();

    CHECK(corrupt.load() == 0);
    CHECK(received.load() == total);
    for (const auto& count : seen) CHECK(count.load(std::memory_order_relaxed) == 1);
}

void test_close_and_timeout() {
    {
        sq::SharedQueue<int> queue(2);
        CHECK(queue.try_push(7));
        queue.close();
        int value = 0;
        CHECK(queue.pop(value));
        CHECK(value == 7);
        CHECK(!queue.pop(value));
        CHECK(!queue.push(8));
        CHECK(!queue.push_for(8, std::chrono::milliseconds(1)));
    }

    {
        sq::SharedQueue<int> queue(2);
        std::atomic<bool> popped{false};
        std::thread waiter([&] {
            int value = -1;
            popped.store(queue.pop(value), std::memory_order_relaxed);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        queue.close();
        waiter.join();
        CHECK(!popped.load());
    }

    {
        sq::SharedQueue<int> queue(2);
        CHECK(queue.try_push(1));
        CHECK(queue.try_push(2));
        std::atomic<bool> pushed{true};
        std::thread waiter([&] {
            pushed.store(queue.push(3), std::memory_order_relaxed);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        queue.close();
        waiter.join();
        CHECK(!pushed.load());
    }

    {
        sq::SharedQueue<int> queue(2);
        int value = 0;
        const auto begin = std::chrono::steady_clock::now();
        CHECK(!queue.pop_for(value, std::chrono::milliseconds(20)));
        const auto elapsed = std::chrono::steady_clock::now() - begin;
        CHECK(elapsed >= std::chrono::milliseconds(15));

        CHECK(queue.try_push(1));
        CHECK(queue.try_push(2));
        CHECK(!queue.push_for(3, std::chrono::milliseconds(20)));
        CHECK(queue.pop(value));
        CHECK(value == 1);
        CHECK(queue.pop(value));
        CHECK(value == 2);
    }
}

}  // namespace

int main(int argc, char** argv) {
    for (int i = 1; i < argc; ++i) {
        if (std::string(argv[i]) == "--stress") g_stress = true;
    }

    test_single_thread_reuse();
    test_try_full_and_reuse();
    test_close_and_timeout();

    const unsigned rounds = g_stress ? 12 : 3;
    const unsigned producers = g_stress ? 16 : 8;
    const std::uint64_t per_producer = g_stress ? 20000 : 4000;
    for (unsigned round = 0; round < rounds; ++round) {
        test_many_producers_one_consumer(producers, per_producer);
    }
    test_many_producers_many_consumers(g_stress ? 16 : 8, g_stress ? 4 : 4,
                                       g_stress ? 20000 : 4000);

    std::cout << "checks=" << g_checks << " failures=" << g_failures
              << (g_stress ? " mode=stress" : " mode=default") << '\n';
    if (g_failures != 0) {
        std::cerr << "TEST_FAILED\n";
        return 1;
    }
    std::cout << "TEST_OK\n";
    return 0;
}
