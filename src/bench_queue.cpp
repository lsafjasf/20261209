#include "../include/shared_queue.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#include <sys/resource.h>
#endif

namespace {

using Clock = std::chrono::steady_clock;
using sq::SharedQueue;

std::uint64_t now_ns() {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            Clock::now().time_since_epoch())
            .count());
}

template <std::size_t kPayloadBytes>
struct BenchMessage {
    std::uint64_t id = 0;
    std::uint64_t producer = 0;
    std::uint64_t producer_seq = 0;
    std::uint64_t send_ns = 0;
    std::uint64_t checksum = 0;
    std::uint32_t payload_len = 0;
    std::uint32_t magic = 0;
    std::array<std::uint8_t, kPayloadBytes> payload{};
};

constexpr std::uint32_t kMagic = 0x51554551U;
constexpr std::uint64_t kFnvOffset = 1469598103934665603ULL;
constexpr std::uint64_t kFnvPrime = 1099511628211ULL;

std::uint64_t fnv1a(const std::uint8_t* data, std::size_t length,
                    std::uint64_t hash = kFnvOffset) {
    for (std::size_t i = 0; i < length; ++i) {
        hash ^= data[i];
        hash *= kFnvPrime;
    }
    return hash;
}

template <std::size_t kPayloadBytes>
std::uint64_t message_checksum(const BenchMessage<kPayloadBytes>& message) {
    const auto* bytes = reinterpret_cast<const std::uint8_t*>(&message);
    const std::size_t checksum_offset = offsetof(BenchMessage<kPayloadBytes>, checksum);
    const std::size_t checksum_end = checksum_offset + sizeof(std::uint64_t);
    std::uint64_t hash = fnv1a(bytes, checksum_offset);
    hash = fnv1a(bytes + checksum_end, sizeof(message) - checksum_end, hash);
    return hash;
}

template <std::size_t kPayloadBytes>
BenchMessage<kPayloadBytes> make_message(std::uint64_t id, unsigned producer,
                                          std::uint64_t producer_seq,
                                          unsigned payload_bytes) {
    BenchMessage<kPayloadBytes> message;
    message.id = id;
    message.producer = producer;
    message.producer_seq = producer_seq;
    message.payload_len = payload_bytes;
    message.magic = kMagic;
    for (std::size_t i = 0; i < kPayloadBytes; ++i) {
        message.payload[i] = static_cast<std::uint8_t>(
            (id * 131U + static_cast<std::uint64_t>(i) * 17U +
             (i >> 3) * 3U + producer * 31U) & 0xffU);
    }
    message.checksum = message_checksum(message);
    return message;
}

template <std::size_t kPayloadBytes>
bool verify_message(const BenchMessage<kPayloadBytes>& message,
                     unsigned expected_payload) {
    if (message.magic != kMagic || message.payload_len != expected_payload) {
        return false;
    }
    if (message.checksum != message_checksum(message)) return false;
    for (unsigned i = 0; i < message.payload_len; ++i) {
        const std::uint8_t expected = static_cast<std::uint8_t>(
            (message.id * 131U + static_cast<std::uint64_t>(i) * 17U +
             (i >> 3) * 3U + message.producer * 31U) & 0xffU);
        if (message.payload[i] != expected) return false;
    }
    return true;
}

struct Options {
    unsigned producers = 8;
    std::uint64_t messages = 1'000'000;
    unsigned payload = 64;
    std::size_t capacity = 65'536;
    bool pin = false;
    bool blocking_consumer = false;
    bool require_slo = false;
    bool fast_verify = false;
    std::uint64_t rate_per_producer = 0;
    bool busy_pace = false;
};

bool parse_args(int argc, char** argv, Options& options) {
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto next_value = [&](const char* name) -> const char* {
            if (i + 1 >= argc) {
                std::cerr << "missing value for " << name << '\n';
                return nullptr;
            }
            return argv[++i];
        };
        if (arg == "--producers") {
            const char* value = next_value("--producers");
            if (!value) return false;
            options.producers = static_cast<unsigned>(std::strtoul(value, nullptr, 10));
        } else if (arg == "--messages") {
            const char* value = next_value("--messages");
            if (!value) return false;
            options.messages = std::strtoull(value, nullptr, 10);
        } else if (arg == "--payload") {
            const char* value = next_value("--payload");
            if (!value) return false;
            options.payload = static_cast<unsigned>(std::strtoul(value, nullptr, 10));
        } else if (arg == "--capacity") {
            const char* value = next_value("--capacity");
            if (!value) return false;
            options.capacity = static_cast<std::size_t>(std::strtoull(value, nullptr, 10));
        } else if (arg == "--pin") {
            options.pin = true;
        } else if (arg == "--blocking-consumer") {
            options.blocking_consumer = true;
        } else if (arg == "--require-slo") {
            options.require_slo = true;
        } else if (arg == "--fast-verify") {
            options.fast_verify = true;
        } else if (arg == "--rate-per-producer") {
            const char* value = next_value("--rate-per-producer");
            if (!value) return false;
            options.rate_per_producer = std::strtoull(value, nullptr, 10);
        } else if (arg == "--busy-pace") {
            options.busy_pace = true;
        } else if (arg == "--help" || arg == "-h") {
            std::cout << "usage: bench_queue [--producers N] [--messages N] "
                         "[--payload BYTES] [--capacity SLOTS] "
                         "[--pin] [--blocking-consumer] [--require-slo] "
                         "[--fast-verify] [--rate-per-producer RATE] "
                         "[--busy-pace]\n";
            return false;
        } else {
            std::cerr << "unknown argument: " << arg << '\n';
            return false;
        }
    }
    if (options.producers == 0 || options.producers > 64 ||
        options.messages < options.producers || options.messages > 20'000'000U ||
        options.payload == 0 || options.payload > 256 || options.capacity < 2) {
        std::cerr << "invalid benchmark options\n";
        return false;
    }
    if (options.rate_per_producer > 2'000'000U) {
        std::cerr << "rate-per-producer is too large\n";
        return false;
    }
    return true;
}

#if defined(__linux__)
std::vector<int> available_cpus() {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    if (pthread_getaffinity_np(pthread_self(), sizeof(mask), &mask) != 0) {
        return {};
    }
    std::vector<int> cpus;
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET(cpu, &mask)) cpus.push_back(cpu);
    }
    return cpus;
}

void pin_to_cpu(int cpu) {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(cpu, &mask);
    pthread_setaffinity_np(pthread_self(), sizeof(mask), &mask);
}
#endif

std::uint64_t percentile_ns(const std::vector<std::uint64_t>& samples, double fraction) {
    if (samples.empty()) return 0;
    const std::size_t index = static_cast<std::size_t>(fraction * samples.size());
    return samples[std::min(samples.size() - 1, index)];
}

template <std::size_t kPayloadBytes>
int run_bench(const Options& options) {
    using Message = BenchMessage<kPayloadBytes>;
    SharedQueue<Message> queue(options.capacity);

    std::vector<unsigned char> seen(static_cast<std::size_t>(options.messages), 0);
    std::vector<std::uint64_t> latencies(static_cast<std::size_t>(options.messages), 0);

    std::atomic<std::uint64_t> next_id{0};
    std::atomic<unsigned> ready{0};
    std::atomic<bool> start{false};
    std::atomic<std::uint64_t> corrupt{0};
    std::atomic<std::uint64_t> consumed{0};
    std::uint64_t consumer_end_ns = 0;

#if defined(__linux__)
    const std::vector<int> cpus = options.pin ? available_cpus() : std::vector<int>{};
#endif
    auto pin_role = [&](unsigned role) {
#if defined(__linux__)
        if (!options.pin || cpus.empty()) return;
        const std::size_t thread_count =
            static_cast<std::size_t>(options.producers) + 1;
        const std::size_t cpu_start = cpus.size() >= thread_count
            ? cpus.size() - thread_count
            : 0;
        std::size_t index = cpu_start + static_cast<std::size_t>(role);
        if (index >= cpus.size()) index %= cpus.size();
        const int cpu = cpus[index];
        pin_to_cpu(cpu);
#else
        (void)role;
#endif
    };

    std::thread consumer([&] {
        pin_role(0);
        Message message;
        for (std::uint64_t i = 0; i < options.messages; ++i) {
            if (options.blocking_consumer) {
                if (!queue.pop(message)) {
                    corrupt.fetch_add(1, std::memory_order_relaxed);
                    break;
                }
            } else {
                while (!queue.try_pop(message)) __builtin_ia32_pause();
            }

            const std::uint64_t received_ns = now_ns();
            latencies[static_cast<std::size_t>(i)] = received_ns - message.send_ns;
            bool valid = message.id < options.messages;
            if (valid && options.fast_verify) {
                valid = message.magic == kMagic;
            } else if (valid) {
                valid = verify_message(message, options.payload);
            }
            if (valid) {
                valid = seen[static_cast<std::size_t>(message.id)]++ == 0;
            }
            if (valid) {
                consumed.fetch_add(1, std::memory_order_relaxed);
            } else {
                corrupt.fetch_add(1, std::memory_order_relaxed);
            }
        }
        consumer_end_ns = now_ns();
    });

    std::vector<std::thread> producers;
    producers.reserve(options.producers);
    for (unsigned producer = 0; producer < options.producers; ++producer) {
        producers.emplace_back([&, producer] {
            pin_role(producer + 1);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) __builtin_ia32_pause();

            std::uint64_t local_seq = 0;
            const std::uint64_t pace_base_ns = now_ns();
            while (true) {
                if (options.rate_per_producer != 0) {
                    const std::uint64_t period_ns =
                        1'000'000'000ULL / options.rate_per_producer;
                    const std::uint64_t target_ns =
                        pace_base_ns + local_seq * period_ns;
                    if (options.busy_pace) {
                        while (now_ns() < target_ns) __builtin_ia32_pause();
                    } else {
                        const auto target = Clock::time_point{} +
                                            std::chrono::nanoseconds(target_ns);
                        const auto early = target - std::chrono::microseconds(2);
                        if (early > Clock::time_point{}) {
                            std::this_thread::sleep_until(early);
                        }
                        while (now_ns() < target_ns) __builtin_ia32_pause();
                    }
                }
                const std::uint64_t id = next_id.fetch_add(1, std::memory_order_acq_rel);
                if (id >= options.messages) break;
                Message message = make_message<kPayloadBytes>(
                    id, producer, local_seq++, options.payload);
                message.send_ns = now_ns();
                message.checksum = message_checksum(message);
                queue.push(message);
            }
        });
    }

    while (ready.load(std::memory_order_acquire) != options.producers) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    const std::uint64_t start_ns = now_ns();
    start.store(true, std::memory_order_release);
    for (std::thread& producer : producers) producer.join();
    consumer.join();

    std::sort(latencies.begin(), latencies.end());
    std::uint64_t latency_sum = 0;
    for (const std::uint64_t latency : latencies) latency_sum += latency;
    const std::uint64_t p50 = percentile_ns(latencies, 0.50);
    const std::uint64_t p99 = percentile_ns(latencies, 0.99);
    const std::uint64_t p999 = percentile_ns(latencies, 0.999);
    const std::uint64_t p9999 = percentile_ns(latencies, 0.9999);
    const std::uint64_t maximum = latencies.empty() ? 0 : latencies.back();
    const std::size_t under_100us =
        static_cast<std::size_t>(std::upper_bound(latencies.begin(), latencies.end(),
                                                   std::uint64_t{100000}) -
                                 latencies.begin());

    std::uint64_t missing = 0;
    std::uint64_t duplicate_copies = 0;
    for (unsigned char count : seen) {
        if (count == 0) ++missing;
        if (count > 1) duplicate_copies += static_cast<std::uint64_t>(count - 1);
    }

    const double elapsed_seconds =
        static_cast<double>(consumer_end_ns - start_ns) / 1'000'000'000.0;
    const double throughput = static_cast<double>(options.messages) / elapsed_seconds;
    const bool correctness_ok =
        corrupt.load() == 0 && consumed.load() == options.messages &&
        missing == 0 && duplicate_copies == 0 && latencies.size() == options.messages;
    const bool slo_ok = p999 <= 100'000;

    std::cout << "queue=SharedQueue<" << kPayloadBytes << "B payload> "
              << "producers=" << options.producers << " messages=" << options.messages
              << " capacity=" << options.capacity << " queue_bytes=" << queue.memory_bytes()
              << '\n';
#if defined(__linux__)
    struct rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) == 0) {
        std::cout << "max_rss_kb=" << usage.ru_maxrss << '\n';
    }
#endif
    std::cout << "throughput_msg_s=" << static_cast<std::uint64_t>(throughput)
              << " elapsed_s=" << elapsed_seconds << '\n';
    std::cout << "latency_ns p50=" << p50 << " p99=" << p99 << " p999=" << p999
              << " p9999=" << p9999 << " max=" << maximum
              << " under_100us=" << under_100us << '/' << latencies.size() << '\n';
    std::cout << "correctness corrupt=" << corrupt.load()
              << " consumed=" << consumed.load() << " missing=" << missing
              << " duplicate_copies=" << duplicate_copies << '\n';
    std::cout << "RESULT_JSON {\"throughput_msg_s\":" << throughput
              << ",\"p50_ns\":" << p50 << ",\"p99_ns\":" << p99
              << ",\"p999_ns\":" << p999 << ",\"p9999_ns\":" << p9999
              << ",\"max_ns\":" << maximum << ",\"under_100us\":" << under_100us
              << ",\"correctness_ok\":" << (correctness_ok ? "true" : "false")
              << ",\"slo_p999_ok\":" << (slo_ok ? "true" : "false") << "}\n";

    if (!correctness_ok) {
        std::cerr << "BENCH_FAIL: message integrity check failed\n";
        return 1;
    }
    if (options.require_slo && !slo_ok) {
        std::cerr << "SLO_FAIL: p999 latency " << p999 << " ns exceeds 100000 ns\n";
        return 3;
    }
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    Options options;
    if (!parse_args(argc, argv, options)) {
        if (argc == 2 &&
            (std::string(argv[1]) == "--help" || std::string(argv[1]) == "-h")) {
            return 0;
        }
        return 2;
    }

    if (options.payload <= 64) return run_bench<64>(options);
    if (options.payload <= 128) return run_bench<128>(options);
    return run_bench<256>(options);
}
