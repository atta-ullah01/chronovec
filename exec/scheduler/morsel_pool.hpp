#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace chronovec {

// Lock-free atomic-index morsel scheduler over a persistent worker thread pool.
// Workers avoid false sharing by receiving their dense worker_id in [0, num_threads).
class MorselPool {
public:
    explicit MorselPool(size_t num_threads = 0) {
        if (num_threads == 0) {
            if (const char* env = std::getenv("CHRONOVEC_THREADS")) {
                long v = std::atol(env);
                if (v > 0) num_threads = static_cast<size_t>(v);
            }
        }
        if (num_threads == 0) {
            size_t hw = std::thread::hardware_concurrency();
            num_threads = hw == 0 ? 4 : std::min<size_t>(hw, 12);
        }
        num_threads_ = std::max<size_t>(1, num_threads);

        // Spawn (num_threads_ - 1) background workers; calling thread acts as worker 0.
        workers_.reserve(num_threads_ - 1);
        for (size_t i = 1; i < num_threads_; ++i) {
            workers_.emplace_back([this, i]() { worker_loop(i); });
        }
    }

    ~MorselPool() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            stop_ = true;
            ++epoch_;
        }
        cv_start_.notify_all();
        for (auto& t : workers_) {
            if (t.joinable()) t.join();
        }
    }

    MorselPool(const MorselPool&) = delete;
    MorselPool& operator=(const MorselPool&) = delete;

    size_t num_threads() const noexcept { return num_threads_; }

    // Runs `fn(size_t worker_id, size_t item_idx)` for item_idx in [0, total_items).
    template <typename Fn>
    void parallel_for(size_t total_items, Fn&& fn) {
        if (total_items == 0) return;
        if (num_threads_ == 1 || total_items == 1 || in_worker_thread()) {
            for (size_t i = 0; i < total_items; ++i) {
                fn(size_t{0}, i);
            }
            return;
        }

        std::lock_guard<std::mutex> call_lock(dispatch_mu_);
        std::exception_ptr first_exc;
        std::mutex exc_mu;
        std::atomic<size_t> next_item{0};

        std::function<void(size_t)> task = [&](size_t worker_id) {
            try {
                while (true) {
                    size_t idx = next_item.fetch_add(1, std::memory_order_relaxed);
                    if (idx >= total_items) break;
                    fn(worker_id, idx);
                }
            } catch (...) {
                std::lock_guard<std::mutex> el(exc_mu);
                if (!first_exc) first_exc = std::current_exception();
            }
        };

        {
            std::lock_guard<std::mutex> lock(mu_);
            current_task_ = &task;
            active_workers_ = num_threads_ - 1;
            ++epoch_;
        }
        cv_start_.notify_all();

        // Calling thread executes as worker 0.
        task(0);

        {
            std::unique_lock<std::mutex> lock(mu_);
            cv_done_.wait(lock, [this]() { return active_workers_ == 0; });
            current_task_ = nullptr;
        }

        if (first_exc) {
            std::rethrow_exception(first_exc);
        }
    }

private:
    static bool& in_worker_thread() noexcept {
        thread_local bool flag = false;
        return flag;
    }

    void worker_loop(size_t worker_id) {
        in_worker_thread() = true;
        uint64_t seen_epoch = 0;
        while (true) {
            std::function<void(size_t)>* task_ptr = nullptr;
            {
                std::unique_lock<std::mutex> lock(mu_);
                cv_start_.wait(lock, [this, seen_epoch]() {
                    return stop_ || epoch_ != seen_epoch;
                });
                if (stop_) return;
                seen_epoch = epoch_;
                task_ptr = current_task_;
            }
            if (task_ptr) {
                (*task_ptr)(worker_id);
            }
            {
                std::lock_guard<std::mutex> lock(mu_);
                if (--active_workers_ == 0) {
                    cv_done_.notify_one();
                }
            }
        }
    }

    size_t num_threads_ = 1;
    std::vector<std::thread> workers_;
    std::mutex dispatch_mu_;
    std::mutex mu_;
    std::condition_variable cv_start_;
    std::condition_variable cv_done_;
    uint64_t epoch_ = 0;
    size_t active_workers_ = 0;
    bool stop_ = false;
    std::function<void(size_t)>* current_task_ = nullptr;
};

}  // namespace chronovec
