// Package config 集中管理服务端与客户端的所有可调参数。
// 把超时、包大小、TLS、鉴权、限流、协程池等配置放在一处，
// 方便按环境覆盖，也让 README 中的每个特性都能找到对应开关。
package config

import "time"

// ServerConfig 是服务端运行所需的全部配置。
type ServerConfig struct {
	// 监听地址，形如 ":9000"。
	ListenAddr string

	// ---- 超时相关 ----
	ReadTimeout  time.Duration // 单次读超时：读不到完整帧则断开，防止慢连接占用资源。
	WriteTimeout time.Duration // 单次写超时：写阻塞超过该时间则断开。
	IdleTimeout  time.Duration // 空闲超时：超过该时间没有任何读事件（含心跳）则断开。

	// ---- 包与协议 ----
	MaxFrameBytes int // 最大包大小限制：超过则拒绝，防止内存被超大包打爆。

	// ---- 并发控制 ----
	MaxConns       int // 连接级限流：服务端同时持有的最大连接数。
	WorkerPoolSize int // worker pool 大小：处理业务的固定 goroutine 数量。
	WorkerQueueLen int // worker pool 任务队列长度。

	// ---- 请求级限流（令牌桶）----
	RequestRatePerSec float64 // 每个连接每秒允许的请求数。
	RequestBurst      int     // 突发容量。

	// ---- 安全 ----
	TLSCertFile  string   // TLS 证书路径，为空则使用明文 TCP。
	TLSKeyFile   string   // TLS 私钥路径。
	AuthToken    string   // Token 鉴权：握手后第一帧必须带正确 token。
	IPBlacklist  []string // IP 黑名单：命中则直接拒绝连接。

	// ---- 优雅关闭 ----
	DrainTimeout time.Duration // 优雅下线时等待在途请求完成的最长时间。

	// ---- 可观测 ----
	MetricsAddr string // Prometheus 指标 HTTP 监听地址，形如 ":9100"。
}

// ClientConfig 是客户端运行所需的全部配置。
type ClientConfig struct {
	ServerAddr string // 服务端地址。

	// ---- 超时相关 ----
	DialTimeout  time.Duration // 连接超时：建立 TCP/TLS 的最长等待时间。
	ReadTimeout  time.Duration // 读超时。
	WriteTimeout time.Duration // 写超时。
	RequestTimeout time.Duration // 单个请求等待响应的超时（基于 ReqID 映射）。

	// ---- 包与协议 ----
	MaxFrameBytes int // 最大包大小限制。

	// ---- 心跳 ----
	HeartbeatInterval time.Duration // 心跳发送间隔。

	// ---- 重连与连接池 ----
	PoolSize        int           // 连接池大小：池中维持的连接数量。
	ReconnectMin    time.Duration // 自动重连的最小退避。
	ReconnectMax    time.Duration // 自动重连的最大退避。

	// ---- 安全 ----
	TLSEnable          bool   // 是否使用 TLS。
	TLSServerName      string // TLS SNI / 证书校验用的服务名。
	TLSInsecureSkip    bool   // 是否跳过证书校验（仅本地自签调试用）。
	TLSCACertFile      string // 自定义 CA 证书路径，用于校验自签服务端。
	AuthToken          string // Token 鉴权。

	// ---- 压缩 ----
	Compression string // 压缩方式："none" / "gzip" / "snappy"。
}

// DefaultServerConfig 返回一份可直接运行的服务端默认配置。
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		ListenAddr:        ":9000",
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxFrameBytes:     4 << 20, // 4 MiB
		MaxConns:          1024,
		WorkerPoolSize:    64,
		WorkerQueueLen:    1024,
		RequestRatePerSec: 200,
		RequestBurst:      400,
		DrainTimeout:      20 * time.Second,
		MetricsAddr:       ":9100",
	}
}

// DefaultClientConfig 返回一份可直接运行的客户端默认配置。
func DefaultClientConfig() ClientConfig {
	return ClientConfig{
		ServerAddr:        "127.0.0.1:9000",
		DialTimeout:       5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      10 * time.Second,
		RequestTimeout:    8 * time.Second,
		MaxFrameBytes:     4 << 20,
		HeartbeatInterval: 15 * time.Second,
		PoolSize:          4,
		ReconnectMin:      200 * time.Millisecond,
		ReconnectMax:      5 * time.Second,
		Compression:       "snappy",
	}
}
