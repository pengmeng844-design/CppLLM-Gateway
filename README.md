# CppLLM-Gateway (v0.4.0)

基于 C++17 构建的高性能大模型推理网关，提供响应缓存、并发防击穿与流量治理能力，并已完成与本地 `llama.cpp` 推理引擎的端到端集成。

## 系统架构与技术栈
- **核心网关 (`:8080`)**：C++17、CMake、`cpp-httplib`、`nlohmann/json`、OpenSSL (SHA-256)
- **缓存与状态存储**：Redis 7 (Docker) —— 请求体哈希缓存与滑动/固定窗口计数
- **推理后端 (`:8081`)**：`llama.cpp` (`llama-server`) + `Qwen2.5-1.5B-Instruct-Q4_K_M`
- **联网工具实验层 (`:8082`)**：Python 3 轻量 Agent（实时时钟、气象接口、百科/搜索摘要注入）

## 快速部署与接口示例
```bash
mkdir -p build && cd build && cmake .. && make -j2
./llm_gateway
# 健康检查与指标监控
curl [http://127.0.0.1:8080/health](http://127.0.0.1:8080/health)
curl [http://127.0.0.1:8080/metrics](http://127.0.0.1:8080/metrics)
**片段 B（追加实测性能基准与项目局限说明）：**
```bash
cat << 'EOF' >> README.md

## 性能实测归档（v0.4.0 端到端联调）
- **测试环境与条件**：阿里云 ECS（2 vCPU / 4 GiB RAM / Ubuntu 24.04 + 4GB Swap），纯 CPU 推理（2 线程，上下文 2048），后端挂载 `Qwen2.5-1.5B-Instruct-Q4_K_M`。
- **缓存加速效果**：首次推理（`X-Cache-Status: MISS`）耗时约 **14.3s**；相同请求命中 Redis 缓存（`X-Cache-Status: HIT`）延迟降至 **2.7ms**。
- **并发防击穿（Singleflight）**：50 并发相同请求压测下，成功合并拦截 **49 次**重复上游推理，仅放行 1 次至 `llama-server`。

## 当前版本局限（Known Limitations）
1. **端侧算力与模型上限**：受限于 2 核 4G 纯 CPU 算力，1.5B 量化小模型首字与完整生成速度较慢，复杂逻辑推理与事实准确性有限（当前主要作为网关压测探针，生产环境建议将上游切换为云端大模型 API）。
2. **Agent 联网增强定位**：端口 `8082` 的 Python 联网层仅为基于规则与摘要注入的基础工具增强原型，尚不具备多步自主规划（ReAct）与复杂工具编排能力。
