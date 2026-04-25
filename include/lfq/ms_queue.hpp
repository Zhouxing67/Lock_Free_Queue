#pragma once

#include <atomic>
#include <optional>
#include <utility>

#include "lfq/hazard_domain.hpp"

namespace lfq {

// Michael-Scott lock-free queue.
// A dummy sentinel node is always present so enqueue/dequeue can operate with
// uniform logic and single-word CAS operations on head/tail pointers.
template <typename T>
class MSQueue {
public:
    MSQueue()
        : head_(new Node()), tail_(head_.load(std::memory_order_relaxed)) {}

    MSQueue(const MSQueue&) = delete;
    MSQueue& operator=(const MSQueue&) = delete;

    ~MSQueue() {
        while (dequeue().has_value()) {
        }

        Node* sentinel = head_.load(std::memory_order_relaxed);
        delete sentinel;
        domain_.scan();
    }

    template <typename U>
    void enqueue(U&& value) {
        Node* node = new Node(std::forward<U>(value));

        while (true) {
            HazardDomain::HazardGuard tail_guard(domain_);
            Node* tail = tail_guard.protect(tail_);
            Node* next = tail->next.load(std::memory_order_acquire);

            if (tail != tail_.load(std::memory_order_acquire)) {
                continue;
            }

            if (next == nullptr) {
                if (tail->next.compare_exchange_weak(
                        next,
                        node,
                        std::memory_order_release,
                        std::memory_order_relaxed)) {
                    tail_.compare_exchange_strong(
                        tail,
                        node,
                        std::memory_order_release,
                        std::memory_order_relaxed);
                    return;
                }
            } else {
                // Tail is behind, help advance it.
                tail_.compare_exchange_strong(
                    tail,
                    next,
                    std::memory_order_release,
                    std::memory_order_relaxed);
            }
        }
    }

    std::optional<T> dequeue() {
        while (true) {
            HazardDomain::HazardGuard head_guard(domain_);
            Node* head = head_guard.protect(head_);

            HazardDomain::HazardGuard next_guard(domain_);
            Node* next = next_guard.protect(head->next);

            if (head != head_.load(std::memory_order_acquire)) {
                continue;
            }

            if (next == nullptr) {
                return std::nullopt;
            }

            Node* tail = tail_.load(std::memory_order_acquire);
            if (head == tail) {
                // Tail is behind, help another thread by advancing it.
                tail_.compare_exchange_strong(
                    tail,
                    next,
                    std::memory_order_release,
                    std::memory_order_relaxed);
                continue;
            }

            if (head_.compare_exchange_strong(
                    head,
                    next,
                    std::memory_order_release,
                    std::memory_order_relaxed)) {
                std::optional<T> result = std::move(next->value);
                domain_.retire(head, &MSQueue::delete_node);
                return result;
            }
        }
    }

    bool empty() const {
        Node* head = head_.load(std::memory_order_acquire);
        return head->next.load(std::memory_order_acquire) == nullptr;
    }

private:
    struct Node {
        Node() = default;

        template <typename U>
        explicit Node(U&& value_in) : value(std::forward<U>(value_in)) {}

        std::atomic<Node*> next{nullptr};
        std::optional<T> value;
    };

    static void delete_node(void* ptr) {
        delete static_cast<Node*>(ptr);
    }

    mutable HazardDomain domain_;
    std::atomic<Node*> head_;
    std::atomic<Node*> tail_;
};

}  // namespace lfq
