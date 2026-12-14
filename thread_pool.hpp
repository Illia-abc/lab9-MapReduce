#pragma once
 
#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>
 
#include "safe_queue.hpp"
 
// Пул робочих потоків на основі SafeQueue.
class ThreadPool {
public:
    // За замовчуванням кількість потоків = кількості логічних ядер процесора.
    explicit ThreadPool(std::size_t threads = std::thread::hardware_concurrency()) {
        if (threads == 0) {
            threads = 1;  // hardware_concurrency() може повернути 0
        }
        workers_.reserve(threads);
        for (std::size_t i = 0; i < threads; ++i) {
            workers_.emplace_back([this] { worker_loop(); });
        }
    }
 
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
 
    ~ThreadPool() { shutdown(); }
 
    // Приймає будь-який викликаний об'єкт з довільним набором аргументів
    // і повертає std::future відповідного типу.
    template <typename F, typename... Args>
    auto submit(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>> {
        using R = std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>;
 
        // std::packaged_task не копіюється, а std::function вимагає
        // копійованого об'єкта, тому загортаємо задачу в shared_ptr.
        auto task = std::make_shared<std::packaged_task<R()>>(
            [func = std::forward<F>(f),
             params = std::make_tuple(std::forward<Args>(args)...)]() mutable -> R {
                return std::apply(std::move(func), std::move(params));
            });
 
        std::future<R> result = task->get_future();
 
        // push() сам перевіряє стан зупинки під м'ютексом черги,
        // тому гонки між submit() і shutdown() немає.
        if (!queue_.push([task] { (*task)(); })) {
            throw std::runtime_error("Спроба додати задачу у зупинений ThreadPool");
        }
        return result;
    }
 
    // Забороняє прийом нових задач, але гарантує, що робочі потоки
    // довиконають усі задачі, які вже потрапили в чергу.
    void shutdown() {
        queue_.stop();
        std::lock_guard<std::mutex> lock(join_mutex_);
        for (std::thread& t : workers_) {
            if (t.joinable()) {
                t.join();
            }
        }
    }
 
    std::size_t size() const { return workers_.size(); }
 
private:
    void worker_loop() {
        std::function<void()> job;
        // pop() повертає false лише коли чергу зупинено і вона порожня.
        while (queue_.pop(job)) {
            try {
                job();  // виняток користувацької задачі потрапляє у std::future
            } catch (...) {
                // Сюди виняток не дійде (його ловить packaged_task),
                // але робочий потік не повинен завершитися аварійно.
            }
        }
    }
 
    SafeQueue<std::function<void()>> queue_;
    std::vector<std::thread> workers_;
    std::mutex join_mutex_;
};
