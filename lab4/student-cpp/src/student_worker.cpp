#include "broker.hpp"

#include <charconv>
#include <chrono>
#include <iterator>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace {
using Totals = std::unordered_map<std::string, std::int64_t>;

struct Order {
    std::string id;
    std::string category;
    std::int64_t amount;
    bool paid;
};

bool blank(const std::string& field) {
    return field.find_first_not_of(" \t\r\n\f\v") == std::string::npos;
}

std::optional<Order> parse_order(const std::string& row) {
    const auto fields = split(row, ',');
    if (fields.size() != 4 || blank(fields[0]) || blank(fields[1])) {
        return std::nullopt;
    }

    const auto& status = fields[3];
    if (status != "PAID" && status != "PENDING" && status != "CANCELLED") {
        return std::nullopt;
    }

    const auto& price = fields[2];
    if (price.empty() || price.front() == '-') {
        return std::nullopt;
    }

    std::int64_t amount;
    const auto end = price.data() + price.size();
    const auto [ptr, error] = std::from_chars(price.data(), end, amount);
    if (error != std::errc{} || ptr != end) {
        return std::nullopt;
    }

    return Order{fields[0], fields[1], amount, status == "PAID"};
}
}  // namespace

// partition assigns each category to a single reducer.
//
// Spread the broker's categories evenly by index. Use FNV-1a for other names.
int partition(const std::string& category, int partitions) {
    constexpr std::string_view categories[] = {
        "books", "toys", "electronics", "groceries", "clothing", "home", "sports", "beauty"
    };

    for (int i = 0; i < std::ssize(categories); ++i) {
        if (category == categories[i]) {
            return i % partitions;
        }
    }

    std::uint32_t hash = 2166136261u;
    for (unsigned char byte : category) {
        hash = (hash ^ byte) * 16777619u;
    }
    return hash % partitions;
}

// map publishes paid orders and sends malformed rows to the DLQ.
//
// From level 2, combine by category and use the stable chunk ID across retries.
// Acknowledge only after all writes succeed.
void map(const Chunk& chunk, int partitions, int level, Broker& broker) {
    Totals totals;

    for (const auto& row : chunk.rows) {
        const auto order = parse_order(row);
        if (!order) {
            broker.dlq(row);
            continue;
        }
        if (!order->paid) {
            continue;
        }

        if (level == 1) {
            const int part = partition(order->category, partitions);
            broker.append(part, order->id, order->category, order->amount);
        } else {
            totals[order->category] += order->amount;
        }
    }

    for (const auto& [category, amount] : totals) {
        const auto key = chunk.id + ":" + category;
        broker.append(partition(category, partitions), key, category, amount);
    }

    broker.ack(chunk.tag);
}

// reduce sums contributions in one partition until the broker reports END.
//
// At level 4, count each key once. Commit the entire batch including duplicates.
void reduce(int part, int level, Broker& broker) {
    Totals totals;
    std::unordered_set<std::string> seen;
    int offset = broker.offset(part);

    while (true) {
        const auto batch = broker.read(part, offset, 256);
        if (batch.state == State::END) {
            break;
        }
        if (batch.state == State::WAIT) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            continue;
        }

        for (const auto& record : batch.records) {
            if (level != 4 || seen.insert(record.key).second) {
                totals[record.category] += record.value;
            }
        }

        offset = batch.records.back().offset + 1;
        broker.commit(part, offset);
    }

    for (const auto& [category, total] : totals) {
        if (total != 0) {
            broker.result(part, category, total);
        }
    }
}
