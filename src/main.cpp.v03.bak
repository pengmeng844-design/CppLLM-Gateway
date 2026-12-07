#include <iostream>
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

using json = nlohmann::json;
using Clock = std::chrono::steady_clock;

const std::string REDIS_HOST = "127.0.0.1";
const int REDIS_PORT = 6379;
const std::string REDIS_PASS = "123456";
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
        if (!REDIS_PASS.empty()) {
            redisReply* reply = (redisReply*)redisCommand(ctx_, "AUTH %s", REDIS_PASS.c_str());
            if (reply) freeReplyObject(reply);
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

    httplib::Server svr;
    svr.new_task_queue = [] { return new httplib::ThreadPool(8); };

    svr.Get("/health", [](const httplib::Request&, httplib::Response& res) {
        RedisClient r;
        json resp = {{"status", "ok"}, {"version", "v0.3"}, {"redis_connected", r.is_connected()}};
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
        if (!inference_limiter.try_acquire(1.0)) {
            rate_limited++;
            res.status = 429;
            res.set_header("Retry-After", "2");
            res.set_header("X-Cache-Status", "BYPASS-RATELIMIT");
            res.set_content(R"({"error":{"message":"Rate limit exceeded","type":"rate_limit_error"}})", "application/json");
            std::cout << "[429 RateLimit] 触发令牌桶保护，拒绝超额推理请求！" << std::endl;
            return;
        }

        res.set_header("X-Cache-Status", "MISS");
        if (is_stream) {
            res.set_chunked_content_provider("text/event-stream",
                [req_body = req.body, cache_key](size_t, httplib::DataSink& sink) {
                    httplib::Client cli("127.0.0.1", 8081);
                    cli.set_connection_timeout(5, 0);
                    cli.set_read_timeout(60, 0);
                    std::string recorded;
                    recorded.reserve(4096);

                    httplib::Request upstream_req;
                    upstream_req.method = "POST";
                    upstream_req.path = "/v1/chat/completions";
                    upstream_req.headers = {{"Content-Type", "application/json"}};
                    upstream_req.body = req_body;
                    upstream_req.content_receiver = [&](const char* data, size_t len, uint64_t, uint64_t) {
                        recorded.append(data, len);
                        sink.write(data, len);
                        return true;
                    };

                    auto result = cli.send(upstream_req);
                    if (result && result->status == 200 && recorded.find("[DONE]") != std::string::npos) {
                        RedisClient redis;
                        redis.setex(cache_key, CACHE_TTL_SEC, recorded);
                    }
                    sink.done();
                    return false;
                });
        } else {
            httplib::Client cli("127.0.0.1", 8081);
            cli.set_connection_timeout(5, 0);
            cli.set_read_timeout(60, 0);
            auto result = cli.Post("/v1/chat/completions", req.body, "application/json");
            if (result && result->status == 200) {
                RedisClient redis;
                redis.setex(cache_key, CACHE_TTL_SEC, result->body);
                res.status = 200;
                res.set_content(result->body, "application/json");
            } else {
                res.status = 502;
                res.set_content("{\"error\":\"Upstream unavailable\"}", "application/json");
            }
        }
    });

    std::cout << "CppLLM-Gateway v0.3 (Cache + RateLimiter + Metrics) :8080" << std::endl;
    svr.listen("0.0.0.0", 8080);
    return 0;
}
