#include "aggregator.hpp"

#include <boost/asio/bind_cancellation_slot.hpp>
#include <deque>
#include <iostream>
#include <future>
#include <stop_token>
#include <thread>
#include <unordered_map>

namespace {
namespace asio = boost::asio;
using lab3::clock;
using lab3::price_result;

struct search_state;

struct price_job {
    std::shared_ptr<search_state> state;
    lab3::price_key key;
    std::stop_source stop;
    asio::cancellation_signal cancel;
    clock::time_point queued;
    clock::time_point started;
    int attempts = 0;
    bool active = false;
    bool sent = false;
    bool budget_skipped = false;
    bool finished = false;
};

struct search_state {
    std::shared_ptr<const lab3::search> query;
    std::function<void(lab3::answer)> done;
    std::unordered_map<lab3::price_key, price_result> prices;
    std::vector<std::weak_ptr<price_job>> jobs;
    asio::steady_timer timer;
    clock::time_point cutoff;
    int remaining = 0;
    bool expired = false;
    bool completed = false;
    bool cancelled = false;

    explicit search_state(asio::io_context& io) : timer(io) {}
};

class price_aggregator : public lab3::aggregator {
    lab3::kit& kit_;
    bool blocking_;
    int pool_size_;
    int capacity_;
    int min_budget_ms_;
    int reserve_ms_;
    int settle_ms_;
    int retries_;
    asio::io_context io_;
    asio::executor_work_guard<asio::io_context::executor_type> guard_;
    asio::thread_pool pool_;
    std::thread thread_;
    std::deque<std::shared_ptr<price_job>> queue_;
    std::map<std::string, int> active_airline_;
    std::map<uint64_t, std::shared_ptr<search_state>> searches_active_;
    int active_ = 0;
    int peak_active_ = 0;
    std::size_t peak_queue_ = 0;
    uint64_t searches_ = 0;
    uint64_t calls_ = 0;
    uint64_t expired_ = 0;
    uint64_t skipped_budget_ = 0;
    double service_ms_ = 0;
    double wait_ms_ = 0;
    double max_wait_ms_ = 0;
    double max_airline_load_ = 0;
    clock::time_point started_ = clock::now();

    static double milliseconds(clock::duration d) {
        return std::chrono::duration<double, std::milli>(d).count();
    }

    void deliver(const std::shared_ptr<search_state>& s) {
        std::vector<lab3::answer::route_result> results;
        for (const auto& route : s->query->routes) {
            int price = 0;
            bool missing = false;
            bool no_seats = false;
            for (const auto& flight : route.flights) {
                auto found = s->prices.find(flight.key());
                if (found == s->prices.end()) {
                    missing = true;
                    continue;
                }
                int value = found->second.price_of(flight.id);
                if (value < 0) no_seats = true;
                else price += value;
            }
            if (no_seats) results.push_back(lab3::answer::route_result::no_seats());
            else if (missing) results.push_back(lab3::answer::route_result::unpriced());
            else results.push_back(lab3::answer::route_result::priced(price));
        }
        s->done(lab3::answer::of(*s->query, std::move(results)));
    }

    void finish(const std::shared_ptr<search_state>& s) {
        if (s->completed) return;
        s->completed = true;
        searches_active_.erase(s->query->id);
        s->timer.cancel();
        if ((s->expired || s->cancelled) && settle_ms_ > 0) {
            auto until = std::min(clock::now() + std::chrono::milliseconds(settle_ms_),
                s->query->deadline - std::chrono::milliseconds(1));
            s->timer.expires_at(until);
            s->timer.async_wait([this, s](boost::system::error_code error) {
                if (!error) deliver(s);
            });
        } else {
            deliver(s);
        }
    }

    void complete(const std::shared_ptr<price_job>& job, price_result result) {
        job->active = false;
        active_--;
        active_airline_[job->key.airline]--;
        if (job->sent) {
            calls_++;
            service_ms_ += milliseconds(clock::now() - job->started);
        } else if (job->budget_skipped) {
            skipped_budget_++;
        } else {
            expired_++;
        }
        auto s = job->state;
        if (result.k == price_result::kind::timeout) s->cancelled = true;
        if (result.k == price_result::kind::err && job->attempts <= retries_ &&
            !s->expired && clock::now() < s->cutoff) {
            job->queued = clock::now();
            queue_.push_back(job);
        } else {
            if (result.ok()) s->prices.emplace(job->key, std::move(result));
            job->finished = true;
            s->remaining--;
            if (s->remaining == 0) finish(s);
        }
        dispatch();
    }

    asio::awaitable<price_result> request(std::shared_ptr<price_job> job) {
        auto left = job->state->cutoff - clock::now();
        if (job->state->expired || left < std::chrono::milliseconds(min_budget_ms_)) {
            job->budget_skipped = left > clock::duration::zero();
            co_return price_result{};
        }
        job->sent = true;
        co_return co_await kit_.client.async_get(job->key, job->state->query->id);
    }

    void dispatch() {
        peak_queue_ = std::max(peak_queue_, queue_.size());
        if (active_ >= capacity_) return;
        for (auto it = queue_.begin(); it != queue_.end();) {
            if (active_ >= capacity_) break;
            auto job = *it;
            if (job->finished) {
                it = queue_.erase(it);
                continue;
            }
            if (active_airline_[job->key.airline] >= kit_.limit(job->key.airline)) {
                ++it;
                continue;
            }
            it = queue_.erase(it);
            auto left = job->state->cutoff - clock::now();
            if (left < std::chrono::milliseconds(min_budget_ms_)) {
                job->finished = true;
                if (left > clock::duration::zero()) skipped_budget_++;
                else expired_++;
                if (--job->state->remaining == 0) finish(job->state);
                continue;
            }
            job->active = true;
            job->sent = false;
            job->budget_skipped = false;
            job->attempts++;
            job->started = clock::now();
            double waited = milliseconds(job->started - job->queued);
            wait_ms_ += waited;
            max_wait_ms_ = std::max(max_wait_ms_, waited);
            active_++;
            active_airline_[job->key.airline]++;
            peak_active_ = std::max(peak_active_, active_);
            max_airline_load_ = std::max(max_airline_load_,
                double(active_airline_[job->key.airline]) / kit_.limit(job->key.airline));
            if (blocking_) {
                asio::post(pool_, [this, job] {
                    price_result result;
                    auto left = job->state->cutoff - clock::now();
                    if (left >= std::chrono::milliseconds(min_budget_ms_)) {
                        job->sent = true;
                        result = kit_.client.get(job->key, job->state->query->id,
                            std::chrono::duration_cast<std::chrono::nanoseconds>(left), job->stop.get_token());
                    } else {
                        job->budget_skipped = left > clock::duration::zero();
                    }
                    asio::post(io_, [this, job, result = std::move(result)]() mutable {
                        complete(job, std::move(result));
                    });
                });
            } else {
                asio::co_spawn(io_, request(job), asio::bind_cancellation_slot(job->cancel.slot(),
                    [this, job](std::exception_ptr error, price_result result) mutable {
                        asio::post(io_, [this, job, result = std::move(result)]() mutable {
                            complete(job, std::move(result));
                        });
                    }));
            }
        }
        peak_queue_ = std::max(peak_queue_, queue_.size());
    }

    void expire(const std::shared_ptr<search_state>& s) {
        if (s->completed) return;
        s->expired = true;
        for (auto& weak : s->jobs) {
            auto job = weak.lock();
            if (!job || job->finished) continue;
            if (job->active) {
                if (blocking_) job->stop.request_stop();
                else job->cancel.emit(asio::cancellation_type::all);
            } else {
                job->finished = true;
                expired_++;
                s->remaining--;
            }
        }
        if (s->remaining == 0) finish(s);
        dispatch();
    }

public:
    price_aggregator(lab3::kit& kit, bool blocking)
        : kit_(kit), blocking_(blocking), pool_size_(std::max(1, kit.int_option("pool", 128))),
          capacity_(blocking ? pool_size_ : std::max(1, kit.int_option("inflight", 512))),
          min_budget_ms_(std::max(1, kit.int_option("min_budget_ms", 80))),
          reserve_ms_(std::clamp(kit.int_option("reserve_ms", 10), 1, 100)),
          settle_ms_(std::clamp(kit.int_option("settle_ms", 5), 0, reserve_ms_ - 1)),
          retries_(std::max(0, kit.int_option("retries", 2))),
          guard_(asio::make_work_guard(io_)), pool_(blocking ? pool_size_ : 0) {
        thread_ = std::thread([this] { io_.run(); });
    }

    void search(std::shared_ptr<const lab3::search> query,
                std::function<void(lab3::answer)> done) override {
        asio::post(io_, [this, query, done = std::move(done)]() mutable {
            searches_++;
            auto s = std::make_shared<search_state>(io_);
            s->query = query;
            searches_active_[query->id] = s;
            s->done = std::move(done);
            s->cutoff = query->deadline - std::chrono::milliseconds(reserve_ms_);
            std::unordered_map<lab3::price_key, bool> unique;
            for (const auto& route : query->routes) {
                for (const auto& flight : route.flights) {
                    auto key = flight.key();
                    if (!unique.emplace(key, true).second) continue;
                    auto job = std::make_shared<price_job>();
                    job->state = s;
                    job->key = key;
                    job->queued = clock::now();
                    s->jobs.push_back(job);
                    queue_.push_back(job);
                    s->remaining++;
                }
            }
            if (s->remaining == 0) {
                finish(s);
                return;
            }
            s->timer.expires_at(s->cutoff);
            s->timer.async_wait([this, s](boost::system::error_code error) {
                if (!error) expire(s);
            });
            dispatch();
        });
    }

    ~price_aggregator() override {
        std::promise<void> stopped;
        auto ready = stopped.get_future();
        asio::post(io_, [this, &stopped] {
            std::vector<std::shared_ptr<search_state>> pending;
            for (const auto& entry : searches_active_) pending.push_back(entry.second);
            for (const auto& s : pending) expire(s);
            stopped.set_value();
        });
        ready.wait();
        pool_.join();
        guard_.reset();
        thread_.join();
        double elapsed = milliseconds(clock::now() - started_);
        std::cerr << "DIAG searches=" << searches_ << " calls=" << calls_
                  << " service_ms=" << service_ms_ / std::max<uint64_t>(1, calls_)
                  << " calls_per_search=" << double(calls_) / std::max<uint64_t>(1, searches_)
                  << " busy=" << service_ms_ / std::max(1.0, elapsed)
                  << " capacity=" << capacity_ << " min_budget_ms=" << min_budget_ms_ << " active_max=" << peak_active_ << " queue_max=" << peak_queue_
                  << " queue_wait_ms=" << wait_ms_ / std::max<uint64_t>(1, calls_)
                  << " queue_wait_max_ms=" << max_wait_ms_
                  << " airline_load_max=" << max_airline_load_
                  << " expired_queued=" << expired_ << " skipped_budget=" << skipped_budget_ << '\n';
    }
};

class blocking_aggregator : public price_aggregator {
public:
    explicit blocking_aggregator(lab3::kit& kit) : price_aggregator(kit, true) {}
};

class async_aggregator : public price_aggregator {
public:
    explicit async_aggregator(lab3::kit& kit) : price_aggregator(kit, false) {}
};

LAB3_REGISTER("blocking", blocking_aggregator);
LAB3_REGISTER("async", async_aggregator);
LAB3_REGISTER("student", async_aggregator);
}
