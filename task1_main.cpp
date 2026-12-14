// Лабораторна робота №9, завдання 1: SafeQueue + ThreadPool + тести.
// Збірка: g++ -std=c++20 -O2 -pthread task1_main.cpp -o lab9_task1
 
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
 
#include "thread_pool.hpp"
 
namespace {
 
int f1() { return 42; }
 
std::string f2() { return "Успішне обчислення"; }
 
int f_throws() {
    throw std::runtime_error("Помилка обчислення всередині робочого потоку!");
}
 
// Тест 1: звичайні задачі + задача з винятком + submit після зупинки.
bool test_exceptions_and_future() {
    std::cout << "=== Тест 1: Перевірка винятків та std::future ===\n";
    bool ok = true;
 
    ThreadPool pool;  // кількість потоків = кількості логічних ядер
 
    auto r1 = pool.submit(f1);
    auto r2 = pool.submit(f2);
    // Приклад передачі довільних аргументів
    auto r3 = pool.submit([](int a, int b) { return a + b; }, 20, 22);
    auto bad = pool.submit(f_throws);
 
    std::cout << "Результат f1: " << r1.get() << "\n";
    std::cout << "Результат f2: " << r2.get() << "\n";
    if (r3.get() != 42) {
        std::cout << "[FAIL] Невірний результат задачі з аргументами\n";
        ok = false;
    }
 
    std::cout << "Очікуємо результат аварійної задачі...\n";
    try {
        bad.get();  // виняток повинен перехопитися у головному потоці
        std::cout << "[FAIL] Виняток не було перехоплено\n";
        ok = false;
    } catch (const std::runtime_error& e) {
        std::cout << "[OK] Виняток успішно перехоплено у main: " << e.what() << "\n";
    }
 
    pool.shutdown();
    try {
        pool.submit(f1);
        std::cout << "[FAIL] Задачу прийнято у зупинений пул\n";
        ok = false;
    } catch (const std::runtime_error& e) {
        std::cout << "[OK] Заблоковано submit після зупинки: " << e.what() << "\n";
    }
    return ok;
}
 
// Тест 2: 4 потоки-генератори по 2 500 задач = 10 000 задач.
bool test_stress() {
    constexpr int kProducers = 4;
    constexpr int kTasksPerProducer = 2500;
    constexpr int kTotal = kProducers * kTasksPerProducer;
 
    std::cout << "\n=== Тест 2: Багатопотоковий стрес-тест (" << kTotal << " задач) ===\n";
 
    std::atomic<int> executed{0};
    {
        ThreadPool pool;
 
        std::vector<std::thread> producers;
        producers.reserve(kProducers);
        for (int p = 0; p < kProducers; ++p) {
            producers.emplace_back([&pool, &executed] {
                for (int i = 0; i < kTasksPerProducer; ++i) {
                    pool.submit([&executed] { executed.fetch_add(1, std::memory_order_relaxed); });
                }
            });
        }
        for (auto& t : producers) {
            t.join();
        }
 
        // Плавна зупинка: усі задачі, що вже в черзі, будуть виконані.
        pool.shutdown();
    }
 
    std::cout << "Очікувано виконаних задач: " << kTotal << "\n";
    std::cout << "Фактично виконано задач:   " << executed.load() << "\n";
 
    if (executed.load() == kTotal) {
        std::cout << "[OK] Стрес-тест пройдено без втрат і взаємних блокувань!\n";
        return true;
    }
    std::cout << "[FAIL] Кількість виконаних задач не збігається!\n";
    return false;
}
 
}  // namespace
 
int main() {
    bool ok = test_exceptions_and_future();
    ok = test_stress() && ok;
    return ok ? EXIT_SUCCESS : EXIT_FAILURE;
}
