#include <iostream>
#include <cstdlib>
#include <chrono>
#include <string>
#include <functional>
#include <sstream>
#include <iomanip>
#include <mutex>
#include <atomic>
#include <algorithm>
#include <hiredis/hiredis.h>
#include "httplib.h"
#include "json.hpp"
#include "singleflight.hpp"

using json = nlohmann::json;
using Clock = std::chrono::steady_clock;

const std::string REDIS_HOST = "127.0.0.1";
const int REDIS_PORT = 6379;
const int CACHE_TTL_SEC = 3600;

class TokenBucketLimiter {
public:
    TokenBucketLimiter(double rate_per_sec, double capacity)
        : rate_(rate_per_sec), capacity_(capacity), tokens_(capacity), last_refill_(Clock::now()) {}

    bool try_acquire(double permits = 1.0) {
        std::lock_guard<std::mutex> lock(mtx_);
        auto now = Clock::now();
        double elapsed_sec = std::chrono::duration<double>(now - last_refill_).count();
        if (elapsed_sec > 0) {
            tokens_ = std::min(capacity_, tokens_ + elapsed_sec * rate_);
            last_refill_ = now;
        }
        if (tokens_ >= permits) {
            tokens_ -= permits;
            return true;
        }
        return false;
    }

private:
    std::mutex mtx_;
    double rate_;
    double capacity_;
    double tokens_;
    Clock::time_point last_refill_;
};

class RedisClient {
public:
    RedisClient() {
        struct timeval timeout = {1, 500000};
        ctx_ = redisConnectWithTimeout(REDIS_HOST.c_str(), REDIS_PORT, timeout);
        if (ctx_ == nullptr || ctx_->err) {
            if (ctx_) { redisFree(ctx_); ctx_ = nullptr; }
            return;
        }
        const char* password = std::getenv("REDIS_PASSWORD");
        const bool authenticate = password && *password;
        // A successful TCP connection alone does not imply access to Redis.
        auto* reply = static_cast<redisReply*>(authenticate
            ? redisCommand(ctx_, "AUTH %s", password)
            : redisCommand(ctx_, "PING"));
        const bool ready = reply && reply->type == REDIS_REPLY_STATUS && reply->str &&
            std::string(reply->str, reply->len) == (authenticate ? "OK" : "PONG");
        if (reply) freeReplyObject(reply);
        if (!ready) {
            redisFree(ctx_);
            ctx_ = nullptr;
        }
    }
    ~RedisClient() { if (ctx_) redisFree(ctx_); }
    bool is_connected() const { return ctx_ != nullptr && ctx_->err == 0; }

    bool get(const std::string& key, std::string& out_val) {
        if (!is_connected()) return false;
        redisReply* reply = (redisReply*)redisCommand(ctx_, "GET %b", key.data(), key.size());
        if (!reply) return false;
        bool hit = false;
        if (reply->type == REDIS_REPLY_STRING && reply->str != nullptr) {
            out_val.assign(reply->str, reply->len);
            hit = true;
        }
        freeReplyObject(reply);
        return hit;
    }

    void setex(const std::string& key, int seconds, const std::string& val) {
        if (!is_connected() || val.empty()) return;
        redisReply* reply = (redisReply*)redisCommand(ctx_, "SETEX %b %d %b", key.data(), key.size(), seconds, val.data(), val.size());
        if (reply) freeReplyObject(reply);
    }

private:
    redisContext* ctx_ = nullptr;
};
std::string build_cache_key(const json& req_json) {
    json canonical;
    canonical["model"] = req_json.value("model", "default");
    if (req_json.contains("messages")) canonical["messages"] = req_json["messages"];
    size_t h = std::hash<std::string>{}(canonical.dump());
    std::stringstream ss;
    ss << "llm:cache:" << std::hex << std::setw(16) << std::setfill('0') << h;
    return ss.str();
}

int main() {
    TokenBucketLimiter inference_limiter(1.0, 3.0);
    std::atomic<uint64_t> total_requests{0};
    std::atomic<uint64_t> cache_hits{0};
    std::atomic<uint64_t> cache_misses{0};
    std::atomic<uint64_t> rate_limited{0};
    std::atomic<uint64_t> singleflight_merged{0}, upstream_requests{0};
    SingleflightGroup sf_group;

    httplib::Server svr;
    svr.new_task_queue = [] { return new httplib::ThreadPool(8); };

    svr.Get("/health", [](const httplib::Request&, httplib::Response& res) {
        RedisClient r;
        json resp = {{"status", "ok"}, {"version", "v0.4"}, {"redis_connected", r.is_connected()}};
        res.set_content(resp.dump(), "application/json");
    });

    svr.Get("/metrics", [&](const httplib::Request&, httplib::Response& res) {
        uint64_t tot = total_requests.load();
        uint64_t hits = cache_hits.load();
        double hit_rate = tot > 0 ? (static_cast<double>(hits) / tot * 100.0) : 0.0;
        json stats = {
            {"total_requests", tot}, {"cache_hits", hits},
            {"cache_misses", cache_misses.load()},
            {"rate_limited_429", rate_limited.load()},
            {"singleflight_merged", singleflight_merged.load()},
            {"upstream_requests", upstream_requests.load()},
            {"cache_hit_rate_pct", hit_rate}
        };
        res.set_content(stats.dump(2), "application/json");
    });

    svr.Post("/v1/chat/completions", [&](const httplib::Request& req, httplib::Response& res) {
        total_requests++;
        json req_json;
        try { req_json = json::parse(req.body); }
        catch (...) { res.status = 400; res.set_content(R"({"error":"Invalid JSON"})", "application/json"); return; }

        bool is_stream = req_json.value("stream", false);
        bool skip_cache = req_json.value("no_cache", false);
        std::string cache_key = build_cache_key(req_json) + (is_stream ? ":stream" : ":sync");

        std::string cached_payload;
        bool is_hit = false;
        if (!skip_cache) {
            RedisClient redis;
            is_hit = redis.get(cache_key, cached_payload);
        }

        if (is_hit) {
            cache_hits++;
            res.set_header("X-Cache-Status", "HIT");
            if (is_stream) {
                res.set_chunked_content_provider("text/event-stream",
                    [cached_payload](size_t, httplib::DataSink& sink){
                        sink.write(cached_payload.data(), cached_payload.size());
                        sink.done();
                        return false;
                    });
            } else {
                res.set_content(cached_payload, "application/json");
            }
            return;
        }

        cache_misses++;
        auto sf_res = sf_group.do_call(cache_key, [&]() -> std::pair<int, std::string> {
            if (!inference_limiter.try_acquire(1.0)) {
                rate_limited++;
                return {429, R"({"error":"Rate limit exceeded"})"};
            }
            upstream_requests++;
            httplib::Client cli("127.0.0.1", 8081);
            cli.set_connection_timeout(5, 0);
            cli.set_read_timeout(60, 0);
            auto result = cli.Post("/v1/chat/completions", req.body, "application/json");
            if (result && result->status == 200) {
                if (!skip_cache && result->body.size() <= 262144) {
                    RedisClient redis;
                    redis.setex(cache_key, CACHE_TTL_SEC, result->body);
                }
                return {200, result->body};
            }
            return {502, R"({"error":"Upstream unavailable"})"};
        });

        if (sf_res.merged) {
            singleflight_merged++;
            res.set_header("X-Cache-Status", "MERGED");
        } else {
            res.set_header("X-Cache-Status", sf_res.status == 429 ? "BYPASS-RATELIMIT" : "MISS");
        }
        if (sf_res.status == 429) res.set_header("Retry-After", "2");
        res.status = sf_res.status;
        res.set_content(sf_res.payload, "application/json");
    });

    std::cout << "CppLLM-Gateway v0.4 (Cache + Singleflight + RateLimiter) :8080" << std::endl;
    svr.listen("0.0.0.0", 8080);
    return 0;
}
