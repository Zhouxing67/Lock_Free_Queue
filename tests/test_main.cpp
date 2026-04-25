#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <thread>
#include <vector>

#include "lfq/jthread_pool.hpp"
#include "lfq/ms_queue.hpp"

namespace {

void test_ms_queue_fifo_single_thread() {
    lfq::MSQueue<int> queue;
    queue.enqueue(10);
    queue.enqueue(20);
    queue.enqueue(30);

    assert(queue.dequeue().value() == 10);
    assert(queue.dequeue().value() == 20);
    assert(queue.dequeue().value() == 30);
    assert(!queue.dequeue().has_value());
}

void test_ms_queue_multi_producer_consumer() {
    constexpr int producer_count = 4;
    constexpr int consumer_count = 4;
    constexpr int items_per_producer = 10000;

    lfq::MSQueue<int> queue;
    std::atomic<int> produced{0};
    std::atomic<int> consumed{0};
    std::atomic<std::int64_t> consumed_sum{0};

    std::vector<std::jthread> producers;
    producers.reserve(producer_count);
    for (int p = 0; p < producer_count; ++p) {
        producers.emplace_back([&]() {
            for (int i = 1; i <= items_per_producer; ++i) {
                queue.enqueue(i);
                produced.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    std::vector<std::jthread> consumers;
    consumers.reserve(consumer_count);
    for (int c = 0; c < consumer_count; ++c) {
        consumers.emplace_back([&]() {
            while (consumed.load(std::memory_order_relaxed) < producer_count * items_per_producer) {
                auto value = queue.dequeue();
                if (!value.has_value()) {
                    std::this_thread::yield();
                    continue;
                }

                consumed.fetch_add(1, std::memory_order_relaxed);
                consumed_sum.fetch_add(*value, std::memory_order_relaxed);
            }
        });
    }

    producers.clear();
    consumers.clear();

    const std::int64_t expected_sum =
        static_cast<std::int64_t>(producer_count) * items_per_producer * (items_per_producer + 1) / 2;

    assert(produced.load(std::memory_order_relaxed) == producer_count * items_per_producer);
    assert(consumed.load(std::memory_order_relaxed) == producer_count * items_per_producer);
    assert(consumed_sum.load(std::memory_order_relaxed) == expected_sum);
}

void test_jthread_pool_submit_and_join() {
    lfq::JThreadPool pool(4);

    std::vector<std::future<int>> futures;
    for (int i = 0; i < 64; ++i) {
        futures.push_back(pool.submit([i]() {
            std::this_thread::sleep_for(std::chrono::microseconds(10));
            return i * i;
        }));
    }

    int sum = 0;
    for (auto& fut : futures) {
        sum += fut.get();
    }

    // sum_{i=0}^{63} i^2 = 85344
    assert(sum == 85344);

    pool.shutdown();
}

}  // namespace

int main() {
    std::cout << "Running test_ms_queue_fifo_single_thread..." << std::endl;
    test_ms_queue_fifo_single_thread();
    std::cout << "Running test_ms_queue_multi_producer_consumer..." << std::endl;
    test_ms_queue_multi_producer_consumer();
    std::cout << "Running test_jthread_pool_submit_and_join..." << std::endl;
    test_jthread_pool_submit_and_join();

    std::cout << "All tests passed.\n";
    return 0;
}
