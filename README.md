# CppLLM-Gateway

C++17 推理网关，提供 OpenAI 兼容的 `POST /v1/chat/completions` 接口。项目研究如何复用已生成的回复，以及如何在多个相同请求同时到达时减少重复推理。

## 请求路径

1. [网关](src/main.cpp) 解析请求并生成缓存键，区分流式和非流式请求。
2. Redis 命中时返回完整缓存响应，缓存有效期为 3600 秒。
3. 未命中时通过 [Singleflight](include/singleflight.hpp) 合并并发同键请求。令牌桶控制上游请求速率，超限返回 HTTP 429。
4. 网关向本机 8081 端口的 llama.cpp 服务提交对话请求。

## 本地运行

准备支持 C++17 的编译器、CMake 3.16+、线程库和 hiredis 开发库。在本机启动 Redis（6379）和 llama-server（8081）。网关默认监听所有接口的 8080 端口，请在隔离环境运行，限制外部访问。

```bash
cmake -S . -B build
cmake --build build -j 2
```

Redis 启用密码时，在 Bash 中输入密码并通过环境变量传给网关。不要将实际密码写入源码或提交到仓库。

```bash
read -rsp 'Redis password: ' REDIS_PASSWORD
echo
export REDIS_PASSWORD
./build/llm_gateway
```

无密码的本地 Redis 可以直接启动网关。未设置密码或密码为空时，客户端用 PING 验证连接。认证失败或 Redis 不可用时，网关跳过缓存。检查健康接口的 redis_connected 字段判断缓存连接状态。

## 接口验证

在另一终端执行以下命令，将 model 改为上游配置的模型名。

```bash
curl -sS http://127.0.0.1:8080/health
curl -sS http://127.0.0.1:8080/metrics
curl -i http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen","messages":[{"role":"user","content":"用一句话解释缓存。"}],"stream":false}'
```

重复提交相同请求，观察 X-Cache-Status。测试并发合并时选择未缓存的请求，比较测试前后 upstream_requests 和 singleflight_merged 的增量。

## v0.4.0 历史测试

Ubuntu 24.04、2 vCPU、4 GiB 内存，llama.cpp 使用 2 个 CPU 线程运行 Qwen2.5-1.5B-Instruct-Q4_K_M。

| 场景 | 观测值 |
| --- | --- |
| 首次未命中 | 约 14.3 秒 |
| 同一请求命中 Redis | 约 2.7 毫秒 |
| 50 路同键并发 | 1 次上游推理 |

缓存命中跳过了模型生成。这组数据不能用于估计新问题的推理速度。

## 实验范围

独立的 Python 联网问答原型按规则选择时间、天气或百科查询，将结果摘要补入模型上下文。该原型未包含在本仓库的 CMake 构建中，网关本身不执行多步工具规划。
