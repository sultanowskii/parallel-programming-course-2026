#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

struct Flight {
    int id, dep, arr, from, to, price;
};

struct Route {
    int price, duration;
    std::array<int, 3> ids;
};

bool better(const Route& a, const Route& b) {
    if (a.price != b.price) return a.price < b.price;
    if (a.duration != b.duration) return a.duration < b.duration;
    return a.ids < b.ids;
}

struct Result {
    uint64_t count = 0;
    std::vector<Route> top;
    double ms = 0;

    void add(const Route& route) {
        if (top.size() == 10 && !better(route, top.back())) return;
        auto pos = std::lower_bound(top.begin(), top.end(), route, better);
        top.insert(pos, route);
        if (top.size() > 10) top.pop_back();
    }
};

uint32_t read_number(const unsigned char* p, int size) {
    uint32_t value = 0;
    for (int i = 0; i < size; ++i) value |= uint32_t(p[i]) << (8 * i);
    return value;
}

struct Schedule {
    std::vector<std::string> airports;
    std::vector<std::vector<Flight>> outgoing;
    std::vector<std::vector<Flight>> segments;

    explicit Schedule(const std::string& path) {
        std::ifstream in(path, std::ios::binary | std::ios::ate);
        if (!in) throw std::runtime_error("cannot open " + path);
        auto length = in.tellg();
        if (length < 16) throw std::runtime_error("invalid schedule header");
        std::vector<unsigned char> bytes(static_cast<size_t>(length));
        in.seekg(0);
        in.read(reinterpret_cast<char*>(bytes.data()), bytes.size());
        if (!in || std::string(bytes.begin(), bytes.begin() + 4) != "FLT1") {
            throw std::runtime_error("invalid schedule");
        }
        int n = read_number(bytes.data() + 4, 4);
        int airlines = read_number(bytes.data() + 8, 4);
        int flights = read_number(bytes.data() + 12, 4);
        size_t offset = 16 + size_t(n) * 3 + size_t(airlines) * 2;
        if (n <= 0 || n > 65536 || airlines < 0 || flights < 0 ||
            offset + size_t(flights) * 20 != bytes.size()) {
            throw std::runtime_error("invalid schedule size");
        }
        for (int i = 0; i < n; ++i) {
            airports.emplace_back(reinterpret_cast<char*>(bytes.data() + 16 + i * 3), 3);
        }
        outgoing.resize(n);
        segments.resize(size_t(n) * n);
        for (int i = 0; i < flights; ++i) {
            const unsigned char* p = bytes.data() + offset + size_t(i) * 20;
            Flight f{i, int(read_number(p, 4)), int(read_number(p + 4, 4)),
                     int(read_number(p + 8, 2)), int(read_number(p + 10, 2)),
                     int(read_number(p + 16, 4))};
            if (f.from >= n || f.to >= n) throw std::runtime_error("invalid airport id");
            outgoing[f.from].push_back(f);
            segments[f.from * n + f.to].push_back(f);
        }
        auto by_departure = [](const Flight& a, const Flight& b) {
            if (a.dep != b.dep) return a.dep < b.dep;
            return a.id < b.id;
        };
        for (auto& list : outgoing) std::sort(list.begin(), list.end(), by_departure);
        for (auto& list : segments) std::sort(list.begin(), list.end(), by_departure);
    }

    int airport(const std::string& code) const {
        auto it = std::find(airports.begin(), airports.end(), code);
        if (it == airports.end()) throw std::runtime_error("unknown airport " + code);
        return int(it - airports.begin());
    }
};

struct Query {
    int id, from, to, day;
};

auto departure(const std::vector<Flight>& flights, int time) {
    return std::lower_bound(flights.begin(), flights.end(), time,
                           [](const Flight& flight, int value) { return flight.dep < value; });
}

void visit(const Schedule& schedule, const Query& query, const Flight& first, Result& result) {
    if (query.from == query.to) return;
    if (first.to == query.from) return;
    if (first.to == query.to) {
        ++result.count;
        result.add({first.price, first.arr - first.dep, {first.id, -1, -1}});
        return;
    }
    const auto& second_list = schedule.outgoing[first.to];
    auto second_end = departure(second_list, first.arr + 361);
    for (auto second = departure(second_list, first.arr + 60); second != second_end; ++second) {
        if (second->to == query.from || second->to == first.to) continue;
        int price = first.price + second->price;
        if (second->to == query.to) {
            ++result.count;
            result.add({price, second->arr - first.dep, {first.id, second->id, -1}});
            continue;
        }
        const auto& third_list = schedule.segments[second->to * schedule.airports.size() + query.to];
        auto third_end = departure(third_list, second->arr + 361);
        for (auto third = departure(third_list, second->arr + 60); third != third_end; ++third) {
            ++result.count;
            if (result.top.size() == 10 && price + third->price > result.top.back().price) continue;
            result.add({price + third->price, third->arr - first.dep, {first.id, second->id, third->id}});
        }
    }
}

class Pool {
    std::vector<std::thread> workers;
    std::mutex mutex;
    std::condition_variable ready, finished;
    std::function<void(int)> job;
    int generation = 0, pending = 0;
    bool stopping = false;

public:
    explicit Pool(int threads) {
        for (int id = 0; id < threads; ++id) {
            workers.emplace_back([this, id] {
                int seen = 0;
                std::unique_lock<std::mutex> lock(mutex);
                while (true) {
                    ready.wait(lock, [&] { return stopping || generation != seen; });
                    if (stopping) return;
                    seen = generation;
                    lock.unlock();
                    job(id);
                    lock.lock();
                    if (--pending == 0) finished.notify_one();
                }
            });
        }
    }

    void run(std::function<void(int)> task) {
        std::unique_lock<std::mutex> lock(mutex);
        job = std::move(task);
        pending = workers.size();
        ++generation;
        ready.notify_all();
        finished.wait(lock, [&] { return pending == 0; });
    }

    ~Pool() {
        {
            std::lock_guard<std::mutex> lock(mutex);
            stopping = true;
        }
        ready.notify_all();
        for (auto& worker : workers) worker.join();
    }
};

Result search(const Schedule& schedule, const Query& query, const std::string& mode,
              int threads, int grain, Pool& pool, std::vector<Result>& parts) {
    auto start = Clock::now();
    const auto& list = schedule.outgoing[query.from];
    auto begin = departure(list, query.day * 1440);
    auto end = departure(list, (query.day + 1) * 1440);
    int size = end - begin;
    parts.assign(threads, Result{});
    std::atomic<int> next{0};
    auto work = [&](int id) {
        auto worker_start = Clock::now();
        Result part;
        if (mode == "dynamic") {
            while (true) {
                int first = next.fetch_add(grain, std::memory_order_relaxed);
                if (first >= size) break;
                for (int i = first; i < std::min(first + grain, size); ++i) {
                    visit(schedule, query, begin[i], part);
                }
            }
        } else {
            for (int i = size * id / threads; i < size * (id + 1) / threads; ++i) {
                visit(schedule, query, begin[i], part);
            }
        }
        part.ms = std::chrono::duration<double, std::milli>(Clock::now() - worker_start).count();
        parts[id] = std::move(part);
    };
    if (mode == "seq") work(0);
    else if (mode == "dynamic") pool.run(work);
    else {
        std::vector<std::thread> workers;
        for (int i = 0; i < threads; ++i) workers.emplace_back(work, i);
        for (auto& worker : workers) worker.join();
    }
    Result result;
    for (const auto& part : parts) {
        result.count += part.count;
        for (const auto& route : part.top) result.add(route);
    }
    result.ms = std::chrono::duration<double, std::milli>(Clock::now() - start).count();
    return result;
}

std::vector<int> query_ids(std::string value) {
    std::replace(value.begin(), value.end(), ',', ' ');
    std::istringstream in(value);
    std::vector<int> ids;
    int id;
    while (in >> id) ids.push_back(id);
    if (ids.empty() || !in.eof()) throw std::runtime_error("invalid query list");
    return ids;
}

int main(int argc, char** argv) {
    try {
        std::string mode = "seq", data = "data/schedule.bin", queries_path = "data/queries.txt", stats_path;
        int threads = 1, grain = 1, repeat = 1, warmup = 0;
        std::vector<int> selected;
        for (int i = 1; i < argc; ++i) {
            std::string name = argv[i];
            if (name == "--help") {
                std::cout << "--mode seq|static|dynamic --threads N --grain N --query 1,2,6,11 "
                             "--repeat N --warmup N --stats file.csv --data schedule.bin --queries queries.txt\n";
                return 0;
            }
            if (i + 1 == argc) throw std::runtime_error("missing value for " + name);
            std::string value = argv[++i];
            if (name == "--mode") mode = value;
            else if (name == "--threads") threads = std::stoi(value);
            else if (name == "--grain") grain = std::stoi(value);
            else if (name == "--repeat") repeat = std::stoi(value);
            else if (name == "--warmup") warmup = std::stoi(value);
            else if (name == "--query") selected = query_ids(value);
            else if (name == "--data") data = value;
            else if (name == "--queries") queries_path = value;
            else if (name == "--stats") stats_path = value;
            else throw std::runtime_error("unknown option " + name);
        }
        if (mode != "seq" && mode != "static" && mode != "dynamic") throw std::runtime_error("invalid mode");
        if (threads < 1 || grain < 1 || repeat < 1 || warmup < 0) throw std::runtime_error("invalid numeric option");
        if (mode == "seq") threads = 1;
        Schedule schedule(data);
        std::ifstream input(queries_path);
        if (!input) throw std::runtime_error("cannot open " + queries_path);
        std::vector<Query> queries;
        std::string from, to;
        int day, id = 0;
        while (input >> from >> to >> day) {
            if (day < 0 || day > 6) throw std::runtime_error("invalid day");
            queries.push_back({++id, schedule.airport(from), schedule.airport(to), day});
        }
        for (int wanted : selected) {
            if (wanted < 1 || wanted > int(queries.size())) throw std::runtime_error("invalid query id");
        }
        std::ofstream stats;
        if (!stats_path.empty()) {
            stats.open(stats_path);
            if (!stats) throw std::runtime_error("cannot open " + stats_path);
            stats << "query,mode,threads,grain,repeat,ms,worker,work,worker_ms\n";
            stats << std::fixed << std::setprecision(6);
        }
        Pool pool(mode == "dynamic" ? threads : 0);
        std::cout << std::fixed << std::setprecision(6);
        for (const auto& query : queries) {
            if (!selected.empty() && std::find(selected.begin(), selected.end(), query.id) == selected.end()) continue;
            Result result;
            std::vector<Result> parts;
            for (int run = -warmup; run < repeat; ++run) {
                result = search(schedule, query, mode, threads, grain, pool, parts);
                if (run >= 0 && stats) {
                    for (int worker = 0; worker < threads; ++worker) {
                        stats << query.id << ',' << mode << ',' << threads << ',' << grain << ',' << run
                              << ',' << result.ms << ',' << worker << ',' << parts[worker].count << ','
                              << parts[worker].ms << '\n';
                    }
                }
            }
            std::cout << 'Q' << query.id << ' ' << schedule.airports[query.from] << ' '
                      << schedule.airports[query.to] << ' ' << query.day << " count=" << result.count
                      << " ms=" << result.ms << '\n';
            for (const auto& route : result.top) {
                std::cout << "  " << route.price << ' ' << route.duration << ' ' << route.ids[0];
                for (int i = 1; i < 3 && route.ids[i] >= 0; ++i) std::cout << '-' << route.ids[i];
                std::cout << '\n';
            }
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
