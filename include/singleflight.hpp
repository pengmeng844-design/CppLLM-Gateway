#pragma once
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

struct SingleflightResult {
    int status = 502;
    std::string payload;
    bool merged = false;
};

class SingleflightGroup {
private:
    struct Call {
        std::mutex mtx;
        std::condition_variable cv;
        bool finished = false;
        int status = 502;
        std::string payload;
    };
    std::mutex map_mtx_;
    std::unordered_map<std::string, std::shared_ptr<Call>> inflight_;

public:
    SingleflightResult do_call(const std::string& key,
                               std::function<std::pair<int, std::string>()> fn,
                               int wait_timeout_sec = 65) {
        std::shared_ptr<Call> call;
        bool is_leader = false;
        {
            std::lock_guard<std::mutex> lk(map_mtx_);
            auto it = inflight_.find(key);
            if (it != inflight_.end()) {
                call = it->second;
            } else {
                call = std::make_shared<Call>();
                inflight_[key] = call;
                is_leader = true;
            }
        }
        if (!is_leader) {
            std::unique_lock<std::mutex> lk(call->mtx);
            bool ok = call->cv.wait_for(lk, std::chrono::seconds(wait_timeout_sec),
                                        [&] { return call->finished; });
            if (!ok) return {504, R"({"error":"Singleflight follower timeout"})", true};
            return {call->status, call->payload, true};
        }
        struct Guard {
            SingleflightGroup* grp;
            const std::string& k;
            std::shared_ptr<Call> c;
            ~Guard() {
                {
                    std::lock_guard<std::mutex> lk(grp->map_mtx_);
                    auto it = grp->inflight_.find(k);
                    if (it != grp->inflight_.end() && it->second == c) grp->inflight_.erase(it);
                }
                {
                    std::lock_guard<std::mutex> lk(c->mtx);
                    c->finished = true;
                }
                c->cv.notify_all();
            }
        } guard{this, key, call};

        auto res = fn();
        {
            std::lock_guard<std::mutex> lk(call->mtx);
            call->status = res.first;
            call->payload = std::move(res.second);
        }
        return {call->status, call->payload, false};
    }
};
