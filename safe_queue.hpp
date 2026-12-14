#pragma once
 
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <queue>
#include <utility>
 
// Потокобезпечна черга для моделі "постачальники -> робочі потоки".
// Усі операції (читання, запис, зміна стану) захищені одним м'ютексом.
template <typename T>
class SafeQueue {
public:
    SafeQueue() = default;
    SafeQueue(const SafeQueue&) = delete;
    SafeQueue& operator=(const SafeQueue&) = delete;
 
    // Додає елемент. Повертає false, якщо черга вже зупинена
    // (нові елементи більше не приймаються).
    bool push(T item) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopped_) {
                return false;
            }
            queue_.push(std::move(item));
        }
        // Повідомляємо поза критичною секцією, щоб не будити потік,
        // який одразу ж заблокується на м'ютексі.
        cv_.notify_one();
        return true;
    }
 
    // Вилучає елемент. Якщо черга порожня - потік засинає (без активного
    // очікування). Умова виходу з очікування перевіряється предикатом,
    // тому хибні пробудження (spurious wakeups) не шкодять.
    // Повертає false, коли черга зупинена І порожня - це сигнал
    // робочому потоку завершити цикл вибірки.
    bool pop(T& out) {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return stopped_ || !queue_.empty(); });
        if (queue_.empty()) {
            return false;  // stopped_ == true і даних більше нема
        }
        out = std::move(queue_.front());
        queue_.pop();
        return true;
    }
 
    // Переводить чергу в стан зупинки: нові елементи не приймаються,
    // а всі потоки, що чекають на дані, миттєво прокидаються.
    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopped_ = true;
        }
        cv_.notify_all();
    }
 
    bool stopped() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return stopped_;
    }
 
    std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.size();
    }
 
private:
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::queue<T> queue_;
    bool stopped_ = false;
};
