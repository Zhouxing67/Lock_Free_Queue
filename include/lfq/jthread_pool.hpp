#pragma once

#include <atomic>
#include <cstddef>
#include <chrono>
#include <functional>
#include <future>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "lfq/ms_queue.hpp"

namespace lfq {

// A small thread pool built on std::jthread.
// Work items are stored in the lock-free MSQueue, while a counting semaphore
// is used only for parking/wakeup of workers (not for queue mutual exclusion).
class JThreadPool {
public:
    explicit JThreadPool(std::size_t worker_count = std::thread::hardware_concurrency())
        : stopping_(false), task_ready_(0) {
        if (worker_count == 0) {
            worker_count = 1;
        }
        workers_.reserve(worker_count);
        for (std::size_t i = 0; i < worker_count; ++i) {
            workers_.emplace_back([this](std::stop_token token) { worker_loop(token); });
        }
    }

    JThreadPool(const JThreadPool&) = delete;
    JThreadPool& operator=(const JThreadPool&) = delete;

    ~JThreadPool() { shutdown(); }

    template <typename Func, typename... Args>
    auto submit(Func&& func, Args&&... args)
        -> std::future<std::invoke_result_t<Func, Args...>> {
        using Result = std::invoke_result_t<Func, Args...>;

        if (stopping_.load(std::memory_order_acquire)) {
            throw std::runtime_error("submit called on a stopped JThreadPool");
        }

        auto task = std::make_shared<std::packaged_task<Result()>>(
            std::bind(std::forward<Func>(func), std::forward<Args>(args)...));

        tasks_.enqueue([task]() { (*task)(); });
        task_ready_.release();
        return task->get_future();
    }

    void shutdown() {
        bool expected = false;
        if (!stopping_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }

        // Wake sleeping workers so they can observe stop requests.
        for (std::size_t i = 0; i < workers_.size(); ++i) {
            task_ready_.release();
        }

        for (auto& worker : workers_) {
            worker.request_stop();
        }

        workers_.clear();
    }

private:
    void worker_loop(std::stop_token token) {
        while (true) {
            if (!task_ready_.try_acquire_for(std::chrono::milliseconds(1))) {
                if (token.stop_requested() && stopping_.load(std::memory_order_acquire) && tasks_.empty()) {
                    return;
                }
                continue;
            }

            if (token.stop_requested() && stopping_.load(std::memory_order_acquire) && tasks_.empty()) {
                return;
            }

            std::optional<std::function<void()>> task = tasks_.dequeue();
            if (task.has_value()) {
                (*task)();
            }
        }
    }

    std::atomic<bool> stopping_;
    std::counting_semaphore<> task_ready_;
    MSQueue<std::function<void()>> tasks_;
    std::vector<std::jthread> workers_;
};

}  // namespace lfq
