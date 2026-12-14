// Лабораторна робота №9, завдання 2: патерн MapReduce для аналізу логів.
// Збірка: g++ -std=c++20 -O2 -pthread task2_main.cpp -o lab9_task2
 
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <future>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
 
#include "thread_pool.hpp"
 
namespace {
 
constexpr std::size_t kRecords = 500000;   // розмір файлу логів
constexpr std::size_t kBatchSize = 5000;   // розмір порції (батчу)
constexpr int kHashRounds = 300;           // "ресурсомістка" операція над рядком
const char* const kLogFile = "server_logs.txt";
 
// ---------------------------------------------------------------------
// 1. Генерація файлу логів
// ---------------------------------------------------------------------
void generate_logs(const std::string& path, std::size_t count) {
    static const char* const kIps[] = {
        "192.168.1.14", "10.0.0.85",     "172.16.4.12",  "10.0.0.103",
        "185.23.14.9",  "192.168.1.99",  "91.204.12.3",  "45.67.89.11",
        "203.0.113.7",  "198.51.100.23", "172.16.8.40",  "10.0.1.15",
        "192.168.2.50", "77.88.55.60",   "8.8.4.4",      "62.149.0.30",
        "94.153.12.8",  "37.57.100.4",   "176.36.2.19",  "31.43.128.77"};
    static const char* const kMethods[] = {"GET", "POST", "PUT", "DELETE"};
    static const char* const kUrls[] = {
        "/api/v1/products", "/api/v1/login",   "/api/v1/orders",
        "/api/v1/cart",     "/api/v1/search?q=laptop", "/api/v1/profile",
        "/api/v1/payments", "/api/v1/recommendations", "/api/v1/orders/842",
        "/api/v1/logout"};
    // Коди відповіді з вагами (відсотки): 5xx ~ 12 %
    static const int kStatuses[] = {200, 201, 301, 401, 404, 500, 502, 503};
    static const int kWeights[] = {60, 8, 3, 6, 11, 6, 3, 3};
 
    std::mt19937 rng(42);  // фіксоване зерно - результат відтворюваний
    std::discrete_distribution<int> status_dist(std::begin(kWeights), std::end(kWeights));
    std::uniform_int_distribution<int> ip_dist(0, static_cast<int>(std::size(kIps)) - 1);
    std::uniform_int_distribution<int> method_dist(0, static_cast<int>(std::size(kMethods)) - 1);
    std::uniform_int_distribution<int> url_dist(0, static_cast<int>(std::size(kUrls)) - 1);
    std::uniform_int_distribution<int> fast_ms(5, 150);
    std::uniform_int_distribution<int> slow_ms(200, 800);
 
    std::ofstream out(path);
    if (!out) {
        std::cerr << "Не вдалося створити файл " << path << "\n";
        std::exit(EXIT_FAILURE);
    }
 
    char line[256];
    for (std::size_t i = 0; i < count; ++i) {
        const int status = kStatuses[status_dist(rng)];
        const int ms = (status >= 500) ? slow_ms(rng) : fast_ms(rng);
        const std::size_t sec_total = i / 20;  // ~20 запитів на секунду
        const int hh = static_cast<int>((10 + sec_total / 3600) % 24);
        const int mm = static_cast<int>((15 + sec_total / 60) % 60);
        const int ss = static_cast<int>(sec_total % 60);
        std::snprintf(line, sizeof(line),
                      "%s [2026-11-19T%02d:%02d:%02d] \"%s %s HTTP/1.1\" %d %dms\n",
                      kIps[ip_dist(rng)], hh, mm, ss, kMethods[method_dist(rng)],
                      kUrls[url_dist(rng)], status, ms);
        out << line;
    }
}
 
// ---------------------------------------------------------------------
// 2. Результат фази Map (частковий) і його злиття (Reduce)
// ---------------------------------------------------------------------
struct Stats {
    std::uint64_t total = 0;        // загальна кількість запитів
    std::uint64_t errors5xx = 0;    // кількість серверних помилок
    std::uint64_t sum_time_ms = 0;  // сумарний час відповіді
    std::uint64_t checksum = 0;     // загальна контрольна сума
    std::unordered_map<std::string, std::uint64_t> ip_freq;   // частоти по IP
    std::unordered_map<std::string, std::uint64_t> url_freq;  // частоти по URL
 
    // Reduce: об'єднання часткових результатів
    void merge(const Stats& other) {
        total += other.total;
        errors5xx += other.errors5xx;
        sum_time_ms += other.sum_time_ms;
        checksum += other.checksum;  // додавання commutative -> порядок не важливий
        for (const auto& [k, v] : other.ip_freq) ip_freq[k] += v;
        for (const auto& [k, v] : other.url_freq) url_freq[k] += v;
    }
 
    bool operator==(const Stats& o) const {
        return total == o.total && errors5xx == o.errors5xx && sum_time_ms == o.sum_time_ms &&
               checksum == o.checksum && ip_freq == o.ip_freq && url_freq == o.url_freq;
    }
};
 
// Ресурсомістка операція: хеш рядка + багато раундів перемішування.
std::uint64_t heavy_hash(std::string_view s) {
    std::uint64_t h = 1469598103934665603ULL;  // FNV-1a
    for (unsigned char c : s) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    for (int i = 0; i < kHashRounds; ++i) {
        h ^= h >> 33;
        h *= 0xff51afd7ed558ccdULL;
        h += static_cast<std::uint64_t>(i);
    }
    return h;
}
 
// Розбір одного рядка логу. Формат:
// IP [timestamp] "METHOD URL HTTP/1.1" STATUS TIMEms
bool parse_line(std::string_view line, std::string_view& ip, std::string_view& url,
                int& status, int& time_ms) {
    const auto sp1 = line.find(' ');
    if (sp1 == std::string_view::npos) return false;
    ip = line.substr(0, sp1);
 
    const auto q1 = line.find('"', sp1);
    if (q1 == std::string_view::npos) return false;
    const auto q2 = line.find('"', q1 + 1);
    if (q2 == std::string_view::npos) return false;
    const std::string_view request = line.substr(q1 + 1, q2 - q1 - 1);  // METHOD URL HTTP/1.1
 
    const auto m_end = request.find(' ');
    if (m_end == std::string_view::npos) return false;
    const auto u_end = request.find(' ', m_end + 1);
    if (u_end == std::string_view::npos) return false;
    url = request.substr(m_end + 1, u_end - m_end - 1);
 
    // Після закриваючої лапки: " STATUS TIMEms"
    const char* p = line.data() + q2 + 1;
    const char* end = line.data() + line.size();
    while (p < end && *p == ' ') ++p;
    status = 0;
    while (p < end && *p >= '0' && *p <= '9') status = status * 10 + (*p++ - '0');
    while (p < end && *p == ' ') ++p;
    time_ms = 0;
    while (p < end && *p >= '0' && *p <= '9') time_ms = time_ms * 10 + (*p++ - '0');
    return status != 0;
}
 
// ---------------------------------------------------------------------
// 3. Фаза Map: обробка одного батчу рядків
// ---------------------------------------------------------------------
Stats map_batch(const std::vector<std::string>& batch) {
    Stats st;
    for (const std::string& line : batch) {
        std::string_view ip, url;
        int status = 0, time_ms = 0;
        if (!parse_line(line, ip, url, status, time_ms)) {
            continue;
        }
        ++st.total;
        if (status >= 500 && status <= 599) ++st.errors5xx;
        st.sum_time_ms += static_cast<std::uint64_t>(time_ms);
        ++st.ip_freq[std::string(ip)];
        ++st.url_freq[std::string(url)];
        st.checksum += heavy_hash(line);
    }
    return st;
}
 
// Читає наступну порцію до kBatchSize рядків. false - файл закінчився.
bool read_batch(std::ifstream& in, std::vector<std::string>& batch) {
    batch.clear();
    std::string line;
    while (batch.size() < kBatchSize && std::getline(in, line)) {
        batch.push_back(std::move(line));
    }
    return !batch.empty();
}
 
using Clock = std::chrono::steady_clock;
 
double ms_since(Clock::time_point start) {
    return std::chrono::duration<double, std::milli>(Clock::now() - start).count();
}
 
// Еталонна однопотокова обробка всього файлу.
Stats run_single(const std::string& path, double& elapsed_ms) {
    const auto start = Clock::now();
    std::ifstream in(path);
    Stats total;
    std::vector<std::string> batch;
    while (read_batch(in, batch)) {
        total.merge(map_batch(batch));
    }
    elapsed_ms = ms_since(start);
    return total;
}
 
// Багатопотокова обробка: головний потік читає порції і віддає їх у пул,
// після закінчення читання збирає результати через std::future (Reduce).
Stats run_mapreduce(const std::string& path, std::size_t threads, double& elapsed_ms) {
    const auto start = Clock::now();
    ThreadPool pool(threads);
    std::ifstream in(path);
 
    std::vector<std::future<Stats>> futures;
    std::vector<std::string> batch;
    while (read_batch(in, batch)) {
        // Кожен потік ізольовано обробляє свій батч (копія/переміщення даних)
        futures.push_back(pool.submit(
            [b = std::move(batch)]() { return map_batch(b); }));
        batch = std::vector<std::string>();  // новий порожній батч після std::move
    }
 
    Stats total;  // Reduce: об'єднання результатів
    for (auto& f : futures) {
        total.merge(f.get());
    }
    pool.shutdown();
    elapsed_ms = ms_since(start);
    return total;
}
 
// ---------------------------------------------------------------------
// Допоміжне виведення
// ---------------------------------------------------------------------
// Доповнення пробілами до ширини width із підрахунком UTF-8 символів.
std::string pad(const std::string& s, std::size_t width) {
    std::size_t len = 0;
    for (unsigned char c : s) {
        if ((c & 0xC0) != 0x80) ++len;
    }
    return s + std::string(width > len ? width - len : 0, ' ');
}
 
std::string fmt(const char* format, double v) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), format, v);
    return buf;
}
 
void print_summary(const Stats& st) {
    std::cout << "\n=== Зведена аналітика серверних логів ===\n";
    std::cout << "Усього оброблено запитів: " << st.total << "\n";
    const double err_pct = st.total ? 100.0 * static_cast<double>(st.errors5xx) / static_cast<double>(st.total) : 0.0;
    const double avg = st.total ? static_cast<double>(st.sum_time_ms) / static_cast<double>(st.total) : 0.0;
    std::printf("Помилки сервера (5xx):    %llu (%.2f%%)\n",
                static_cast<unsigned long long>(st.errors5xx), err_pct);
    std::printf("Середній час відповіді:   %.2f мс\n", avg);
    std::cout << "Контрольна сума безпеки:  " << st.checksum << "\n";
 
    std::vector<std::pair<std::string, std::uint64_t>> ips(st.ip_freq.begin(), st.ip_freq.end());
    std::sort(ips.begin(), ips.end(), [](const auto& a, const auto& b) {
        return a.second != b.second ? a.second > b.second : a.first < b.first;
    });
    std::cout << "Топ-3 найактивніші IP-адреси:\n";
    for (std::size_t i = 0; i < std::min<std::size_t>(3, ips.size()); ++i) {
        std::cout << "  " << (i + 1) << ". " << pad(ips[i].first, 16) << "— "
                  << ips[i].second << " запитів\n";
    }
}
 
}  // namespace
 
int main() {
    std::cout << "Генерація " << kRecords << " записів логів...\n";
    generate_logs(kLogFile, kRecords);
 
    std::cout << "Запуск однопотокового аналізу (Baseline)...\n";
    double t_single = 0;
    const Stats baseline = run_single(kLogFile, t_single);
 
    const std::size_t configs[] = {2, 4, 12};
    double times[3] = {};
    bool valid[3] = {};
    Stats last;
    for (int i = 0; i < 3; ++i) {
        std::cout << "Запуск MapReduce на " << configs[i] << " потоках...\n";
        const Stats result = run_mapreduce(kLogFile, configs[i], times[i]);
        valid[i] = (result == baseline);  // повна перевірка ідентичності
        last = result;
    }
 
    print_summary(last);
 
    std::cout << "\n=== Порівняльний бенчмарк (Single-Thread vs MapReduce ThreadPool) ===\n";
    std::cout << pad("Конфігурація", 18) << pad("Час (мс)", 12) << pad("Прискорення (S)", 18)
              << "Валідація\n";
    std::cout << std::string(62, '-') << "\n";
    std::cout << pad("1 потік (Single)", 18) << pad(fmt("%.2f", t_single), 12)
              << pad("1.00x", 18) << "OK (Еталон)\n";
    for (int i = 0; i < 3; ++i) {
        const std::string label = "Pool (" + std::to_string(configs[i]) + " пот.)";
        std::cout << pad(label, 18) << pad(fmt("%.2f", times[i]), 12)
                  << pad(fmt("%.2fx", t_single / times[i]), 18)
                  << (valid[i] ? "OK" : "ПОМИЛКА") << "\n";
    }
 
    return (valid[0] && valid[1] && valid[2]) ? EXIT_SUCCESS : EXIT_FAILURE;
}
