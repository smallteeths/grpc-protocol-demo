# grpc-protocol-demo

一个用 Go 从零实现的**自定义 TCP 二进制协议**示例，覆盖生产级长连接服务常见的 28 个能力点：连接/读写超时、心跳、ReqID 映射、并发请求与处理、最大包大小、魔数/版本校验、错误响应、优雅关闭、读写协程分离、TLS、Token 鉴权、限流、IP 黑名单、Prometheus 指标、结构化日志、TraceID、worker pool、自动重连、连接池、gzip/snappy 压缩、CRC32、优雅下线 drain。

> 协议信封（`Envelope`）借用 Protobuf 定义（见 `api/protocol.proto`、`internal/pb`），但传输层是**手写的 TCP 帧**，而非 gRPC——因为“读写协程分离、避免并发写 conn、魔数、最大包、CRC32”这些特性正是裸 TCP 协议才需要自己处理的。

---

## 1. 目录结构

```
grpc-protocol-demo/
├── api/protocol.proto        # 协议信封与业务载荷的 proto 定义
├── internal/
│   ├── pb/                   # 手写的 protobuf 绑定（Envelope 等）
│   ├── config/               # 集中配置：超时/包大小/TLS/限流/池大小…
│   ├── protocol/             # 帧编解码、魔数/版本/CRC 校验、gzip/snappy 压缩
│   ├── middleware/           # 指标、日志、TraceID、鉴权、黑名单、限流
│   ├── server/               # TCP/TLS 服务端、worker pool、心跳、drain
│   └── client/               # 客户端：ReqID 映射、心跳、自动重连、连接池
└── cmd/
    ├── server/               # 服务端入口
    └── client/               # 演示客户端入口
```

## 2. 帧格式（wire format）

每个数据包 = **4 字节长度前缀（大端）** + **Protobuf 编码的 `Envelope`**：

```
+-----------------+------------------------------------------+
| length (4B, BE) |  Envelope (protobuf)                     |
+-----------------+------------------------------------------+
```

`Envelope` 字段（`api/protocol.proto`）：

| 字段 | 作用 |
| --- | --- |
| `magic` | 魔数校验，快速识别非法/错连流量 |
| `version` | 版本校验，拒绝不兼容协议 |
| `type` | 消息类型：心跳 / 请求 / 响应 / 错误 |
| `req_id` | 请求-响应 ReqID 映射，客户端据此匹配并发响应 |
| `trace_id` | 链路追踪 TraceID |
| `compression` | 压缩方式：none / gzip / snappy |
| `payload` | 压缩后的业务字节（`BusinessPayload` / `ErrorPayload`）|
| `crc32` | 对 `payload` 的 CRC32 校验 |

长度前缀用于做**粘包/拆包**与**最大包大小限制**；其余校验在解码 `Envelope` 后逐项进行（`internal/protocol/frame.go`）。

---

## 3. 快速开始（一步一步）

### 第 0 步：环境

- Go 1.25+
- 拉取依赖：

```bash
go mod download
```

### 第 1 步：编译

```bash
go build ./...
```

### 第 2 步：启动服务端（明文）

```bash
go run ./cmd/server -listen :9000 -metrics :9100
```

### 第 3 步：运行演示客户端（20 并发、200 请求）

```bash
go run ./cmd/client -addr 127.0.0.1:9000 -c 20 -n 200
```

预期输出（结构化 JSON 日志）：

```json
{"level":"INFO","msg":"连接池就绪，开始压测","concurrency":20,"total":200}
{"level":"INFO","msg":"压测完成","ok":200,"fail":0,"qps":"40000+"}
```

### 第 4 步：查看 Prometheus 指标

```bash
curl -s 127.0.0.1:9100/metrics | grep proto_
```

### 第 5 步：优雅关闭

对服务端进程按 `Ctrl+C`（SIGINT），它会停止接受新连接、等待在途请求在 `DrainTimeout` 内完成，再退出（日志可见“开始优雅下线 → 所有连接已正常结束 → 服务端已下线”）。

---

## 4. 进阶：开启 TLS + Token 鉴权

### 第 1 步：生成自签证书（仅本地调试）

```bash
openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem \
  -days 365 -nodes -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost"
```

### 第 2 步：启动带 TLS 与鉴权的服务端

```bash
go run ./cmd/server -listen :9000 \
  -tls-cert cert.pem -tls-key key.pem \
  -token secret123
```

### 第 3 步：客户端带 TLS 与正确 token

```bash
go run ./cmd/client -addr localhost:9000 \
  -tls -tls-name localhost -tls-ca cert.pem \
  -token secret123 -c 10 -n 100
```

> token 错误时，服务端在鉴权握手阶段返回 `401` 错误响应并断开连接。

### 演示 IP 黑名单 / 限流

```bash
# 拒绝本机（命中后所有连接被拒）
go run ./cmd/server -blacklist "127.0.0.1,10.0.0.0/8"

# 每连接每秒最多 50 个请求，最多 100 个并发连接
go run ./cmd/server -rate 50 -max-conns 100
```

---

## 5. 28 个能力点对照表

| # | 能力 | 实现位置 | 说明 |
| --- | --- | --- | --- |
| 1 | 连接超时 | `client/conn.go` `dialRaw` | `net.Dialer.Timeout` / `tls.DialWithDialer` |
| 2 | 读写超时 | `server/conn.go`、`client/conn.go` | 每次读写前 `SetReadDeadline`/`SetWriteDeadline` |
| 3 | 心跳 | `client/conn.go` `heartbeatLoop`；`server/conn.go` `dispatch` | 客户端周期发心跳，服务端回 ACK |
| 4 | ReqID 映射 | `client/conn.go` `pending map` | 按 `ReqId` 把响应投递给等待者 |
| 5 | 客户端并发请求 | `client/conn.go` `do` | 并发安全，多请求共用一条连接 |
| 6 | 服务端并发处理 | `server/pool.go` + `conn.go` | worker pool 并发处理 |
| 7 | 最大包大小限制 | `protocol/frame.go` | 长度前缀超过 `MaxFrameBytes` 直接拒绝 |
| 8 | 魔数校验 | `protocol/frame.go` `ReadFrame` | `Magic != protocol.Magic` 即拒绝 |
| 9 | 版本校验 | `protocol/frame.go` `ReadFrame` | 不支持的 `version` 拒绝 |
| 10 | 消息类型 | `pb.MessageType` + `server/conn.go` `dispatch` | 心跳/请求/响应/错误 |
| 11 | 错误响应 | `server/message.go` `buildError` | 带错误码与错误信息的 `ErrorPayload` |
| 12 | 优雅关闭 | `cmd/server/main.go` `signal.NotifyContext` | SIGINT/SIGTERM 触发 |
| 13 | 读写协程分离 | `server/conn.go`、`client/conn.go` | 读协程解析、写协程串行写 |
| 14 | 避免并发写 conn | `*/conn.go` `writeCh` + 唯一 `writeLoop` | 所有写经单一通道串行化 |
| 15 | TLS 加密 | `server/server.go` `listen`；`client/conn.go` `dialRaw` | `tls.Listen` / `tls.DialWithDialer` |
| 16 | Token 鉴权 | `middleware/security.go`；握手在 `*/conn.go` | 恒定时间比较，第一帧校验 |
| 17 | 连接级限流 | `server/server.go` `sem` 信号量 | 容量为 `MaxConns` |
| 18 | IP 黑名单 | `middleware/security.go` `Blacklist` | 支持单 IP 与 CIDR |
| 19 | 请求级限流 | `middleware/ratelimit.go` + `server/conn.go` | 每连接令牌桶 `golang.org/x/time/rate` |
| 20 | Prometheus 指标 | `middleware/metrics.go` | `/metrics` 暴露连接/请求/限流/字节数 |
| 21 | 结构化日志 | `middleware/observability.go` | `log/slog` JSON Handler |
| 22 | 链路追踪 TraceID | `middleware/observability.go`；透传于 `Envelope.trace_id` | 客户端生成、服务端透传记录 |
| 23 | 服务端 worker pool | `server/pool.go` | 固定协程数 + 队列背压 |
| 24 | 客户端自动重连 | `client/client.go` `maintain` | 指数退避重连 |
| 25 | 客户端连接池 | `client/client.go` `slots` | round-robin 选择存活连接 |
| 26 | 协议压缩 gzip/snappy | `protocol/codec.go` | 按 `compression` 字段编解码 |
| 27 | CRC32 校验 | `protocol/frame.go`/`codec.go` | 对 payload 计算并校验 |
| 28 | 优雅下线 drain | `server/server.go` `drain` | 等在途请求完成或超时强制关闭 |

---

## 6. 配置项

所有可调参数集中在 `internal/config/config.go`，并通过命令行标志覆盖。

服务端常用标志（`cmd/server`）：

| 标志 | 默认 | 含义 |
| --- | --- | --- |
| `-listen` | `:9000` | 监听地址 |
| `-metrics` | `:9100` | 指标地址（留空关闭）|
| `-tls-cert` / `-tls-key` | 空 | TLS 证书与私钥（留空为明文）|
| `-token` | 空 | Token 鉴权（留空关闭）|
| `-blacklist` | 空 | IP 黑名单，逗号分隔，支持 CIDR |
| `-max-conns` | `1024` | 连接级限流 |
| `-workers` | `64` | worker pool 大小 |
| `-rate` | `200` | 每连接每秒请求数（请求级限流）|
| `-max-frame` | `4MiB` | 最大包大小 |
| `-debug` | `false` | debug 日志 |

客户端常用标志（`cmd/client`）：

| 标志 | 默认 | 含义 |
| --- | --- | --- |
| `-addr` | `127.0.0.1:9000` | 服务端地址 |
| `-token` | 空 | Token |
| `-compression` | `snappy` | 压缩方式 none/gzip/snappy |
| `-pool` | `4` | 连接池大小 |
| `-tls` / `-tls-name` / `-tls-ca` / `-tls-insecure` | — | TLS 相关 |
| `-c` | `10` | 并发数 |
| `-n` | `100` | 请求总数 |
| `-keepalive` | `0` | 压测后保持运行（观察心跳/重连）|

---

## 7. 验证各能力的小实验

- **自动重连**：先开客户端 `-keepalive 30s`，中途重启服务端，客户端日志会出现“连接断开，触发自动重连 → 连接已建立”。
- **请求级限流**：服务端 `-rate 5`，客户端 `-c 50 -n 500`，会看到部分请求返回 `429` 限流错误。
- **最大包大小**：把服务端 `-max-frame` 调小（如 `64`），较大请求会被拒绝并回错。
- **优雅下线**：压测进行中对服务端 `Ctrl+C`，在途请求仍会被处理完。

---

## 8. 重新生成 protobuf（可选）

仓库已内置手写绑定（`internal/pb/pb.go`），无需 protoc 即可运行。若安装了 `protoc`，可重新生成：

```bash
protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
       api/protocol.proto
```
