// Command server 启动自定义 TCP 协议服务端。
// 通过命令行标志覆盖默认配置，并用信号实现优雅下线（drain）。
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"grpc-protocol-demo/internal/config"
	"grpc-protocol-demo/internal/middleware"
	"grpc-protocol-demo/internal/server"
)

func main() {
	cfg := config.DefaultServerConfig()

	flag.StringVar(&cfg.ListenAddr, "listen", cfg.ListenAddr, "监听地址")
	flag.StringVar(&cfg.MetricsAddr, "metrics", cfg.MetricsAddr, "Prometheus 指标地址")
	flag.StringVar(&cfg.TLSCertFile, "tls-cert", "", "TLS 证书路径（留空则明文）")
	flag.StringVar(&cfg.TLSKeyFile, "tls-key", "", "TLS 私钥路径")
	flag.StringVar(&cfg.AuthToken, "token", "", "Token 鉴权（留空则关闭）")
	blacklist := flag.String("blacklist", "", "IP 黑名单，逗号分隔，支持 CIDR")
	flag.IntVar(&cfg.MaxConns, "max-conns", cfg.MaxConns, "最大连接数（连接级限流）")
	flag.IntVar(&cfg.WorkerPoolSize, "workers", cfg.WorkerPoolSize, "worker pool 大小")
	flag.Float64Var(&cfg.RequestRatePerSec, "rate", cfg.RequestRatePerSec, "每连接每秒请求数（请求级限流）")
	flag.IntVar(&cfg.MaxFrameBytes, "max-frame", cfg.MaxFrameBytes, "最大包大小（字节）")
	debug := flag.Bool("debug", false, "开启 debug 日志")
	flag.Parse()

	if *blacklist != "" {
		cfg.IPBlacklist = strings.Split(*blacklist, ",")
	}

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := middleware.NewLogger(level)

	srv := server.New(cfg, server.EchoHandler(), log)

	// 监听中断与终止信号，触发优雅下线。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("服务端启动", "listen", cfg.ListenAddr, "tls", cfg.TLSCertFile != "", "auth", cfg.AuthToken != "")
	if err := srv.Run(ctx); err != nil {
		log.Error("服务端异常退出", "err", err)
		os.Exit(1)
	}
	// 给日志一点时间刷出。
	time.Sleep(50 * time.Millisecond)
}
