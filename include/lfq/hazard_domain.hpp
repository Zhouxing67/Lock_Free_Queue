#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

namespace lfq {

// HazardDomain manages hazard pointers and deferred reclamation.
// Threads acquire one HazardRecord via HazardGuard, publish protected pointers,
// and retire removed nodes. Retired nodes are freed only when no hazard record
// points to them.
class HazardDomain {
public:
    using Deleter = void (*)(void*);

private:
    struct HazardRecord {
        std::atomic<std::thread::id> owner{};
        std::atomic<void*> pointer{nullptr};
    };

    struct RetiredNode {
        void* ptr;
        Deleter deleter;
    };

public:
    class HazardGuard {
    public:
        explicit HazardGuard(HazardDomain& domain)
            : domain_(&domain), record_(domain.acquire_record()) {}

        HazardGuard(const HazardGuard&) = delete;
        HazardGuard& operator=(const HazardGuard&) = delete;

        HazardGuard(HazardGuard&& other) noexcept
            : domain_(std::exchange(other.domain_, nullptr)),
              record_(std::exchange(other.record_, nullptr)) {}

        HazardGuard& operator=(HazardGuard&& other) noexcept {
            if (this != &other) {
                release();
                domain_ = std::exchange(other.domain_, nullptr);
                record_ = std::exchange(other.record_, nullptr);
            }
            return *this;
        }

        ~HazardGuard() { release(); }

        // Protects an atomic pointer and returns a stable snapshot.
        // We retry until the source pointer no longer changes between two reads.
        template <typename T>
        T* protect(const std::atomic<T*>& source) {
            T* observed = nullptr;
            do {
                observed = source.load(std::memory_order_acquire);
                record_->pointer.store(observed, std::memory_order_release);
            } while (observed != source.load(std::memory_order_acquire));
            return observed;
        }

        void clear() {
            if (record_ != nullptr) {
                record_->pointer.store(nullptr, std::memory_order_release);
            }
        }

    private:
        void release() {
            if (domain_ != nullptr && record_ != nullptr) {
                clear();
                domain_->release_record(record_);
            }
            domain_ = nullptr;
            record_ = nullptr;
        }

        HazardDomain* domain_;
        HazardRecord* record_;
    };

    HazardDomain() = default;

    HazardDomain(const HazardDomain&) = delete;
    HazardDomain& operator=(const HazardDomain&) = delete;

    ~HazardDomain() {
        // Best-effort final scan. Callers should ensure quiescence before domain destruction.
        scan();
        std::lock_guard<std::mutex> lock(retired_mutex_);
        for (const RetiredNode& retired : retired_nodes_) {
            retired.deleter(retired.ptr);
        }
        retired_nodes_.clear();
    }

    // Queue nodes removed from the data structure are retired instead of deleted
    // immediately to avoid freeing memory still visible to concurrent readers.
    void retire(void* ptr, Deleter deleter) {
        {
            std::lock_guard<std::mutex> lock(retired_mutex_);
            retired_nodes_.push_back(RetiredNode{ptr, deleter});
            if (retired_nodes_.size() < kScanThreshold) {
                return;
            }
        }
        scan();
    }

    void scan() {
        std::unordered_set<void*> hazard_snapshot;
        {
            std::lock_guard<std::mutex> lock(records_mutex_);
            hazard_snapshot.reserve(records_.size());
            for (const auto& record : records_) {
                void* ptr = record->pointer.load(std::memory_order_acquire);
                if (ptr != nullptr) {
                    hazard_snapshot.insert(ptr);
                }
            }
        }

        std::lock_guard<std::mutex> retired_lock(retired_mutex_);
        auto keep_begin = std::remove_if(
            retired_nodes_.begin(),
            retired_nodes_.end(),
            [&](const RetiredNode& retired) {
                if (hazard_snapshot.contains(retired.ptr)) {
                    return false;
                }
                retired.deleter(retired.ptr);
                return true;
            });
        retired_nodes_.erase(keep_begin, retired_nodes_.end());
    }

private:
    HazardRecord* acquire_record() {
        const std::thread::id current = std::this_thread::get_id();
        {
            std::lock_guard<std::mutex> lock(records_mutex_);
            for (const auto& record : records_) {
                std::thread::id expected{};
                if (record->owner.compare_exchange_strong(
                        expected, current, std::memory_order_acq_rel)) {
                    record->pointer.store(nullptr, std::memory_order_release);
                    return record.get();
                }
            }

            auto record = std::make_unique<HazardRecord>();
            record->owner.store(current, std::memory_order_release);
            records_.push_back(std::move(record));
            return records_.back().get();
        }
    }

    void release_record(HazardRecord* record) {
        record->pointer.store(nullptr, std::memory_order_release);
        record->owner.store(std::thread::id{}, std::memory_order_release);
    }

    static constexpr std::size_t kScanThreshold = 32;

    std::mutex records_mutex_;
    std::vector<std::unique_ptr<HazardRecord>> records_;

    std::mutex retired_mutex_;
    std::vector<RetiredNode> retired_nodes_;
};

}  // namespace lfq
