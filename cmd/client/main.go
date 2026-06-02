// Command client 是演示客户端：建立连接池，并发发送请求，打印结果。
// 用于验证连接超时、心跳、ReqID 映射、并发请求、自动重连、连接池与压缩等能力。
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"grpc-protocol-demo/internal/client"
	"grpc-protocol-demo/internal/config"
	"grpc-protocol-demo/internal/middleware"
)

func main() {
	cfg := config.DefaultClientConfig()

	flag.StringVar(&cfg.ServerAddr, "addr", cfg.ServerAddr, "服务端地址")
	flag.StringVar(&cfg.AuthToken, "token", "", "Token 鉴权")
	flag.StringVar(&cfg.Compression, "compression", cfg.Compression, "压缩方式：none/gzip/snappy")
	flag.IntVar(&cfg.PoolSize, "pool", cfg.PoolSize, "连接池大小")
	flag.BoolVar(&cfg.TLSEnable, "tls", false, "是否启用 TLS")
	flag.StringVar(&cfg.TLSServerName, "tls-name", "", "TLS 服务名（SNI）")
	flag.BoolVar(&cfg.TLSInsecureSkip, "tls-insecure", false, "跳过 TLS 证书校验（仅调试）")
	flag.StringVar(&cfg.TLSCACertFile, "tls-ca", "", "自定义 CA 证书路径")
	concurrency := flag.Int("c", 10, "并发数")
	total := flag.Int("n", 100, "请求总数")
	keepAlive := flag.Duration("keepalive", 0, "发送完后保持运行的时长（用于观察心跳/重连）")
	debug := flag.Bool("debug", false, "开启 debug 日志")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := middleware.NewLogger(level)

	cli := client.New(cfg, log)
	defer cli.Close()

	if !cli.WaitReady(cfg.DialTimeout + 2*time.Second) {
		log.Error("等待连接就绪超时")
		return
	}
	log.Info("连接池就绪，开始压测", "addr", cfg.ServerAddr, "concurrency", *concurrency, "total", *total)

	var ok, fail int64
	var wg sync.WaitGroup
	sem := make(chan struct{}, *concurrency)
	start := time.Now()

	for i := 0; i < *total; i++ {
		sem <- struct{}{}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			ctx, cancel := context.WithTimeout(context.Background(), cfg.RequestTimeout)
			defer cancel()
			payload := []byte(fmt.Sprintf("hello-%d", i))
			resp, err := cli.Request(ctx, "echo", payload)
			if err != nil {
				atomic.AddInt64(&fail, 1)
				log.Debug("请求失败", "i", i, "err", err)
				return
			}
			atomic.AddInt64(&ok, 1)
			log.Debug("请求成功", "i", i, "resp", string(resp))
		}(i)
	}
	wg.Wait()

	elapsed := time.Since(start)
	log.Info("压测完成",
		"ok", atomic.LoadInt64(&ok),
		"fail", atomic.LoadInt64(&fail),
		"elapsed", elapsed.String(),
		"qps", fmt.Sprintf("%.0f", float64(*total)/elapsed.Seconds()),
	)

	if *keepAlive > 0 {
		log.Info("保持运行以观察心跳/重连", "duration", keepAlive.String())
		time.Sleep(*keepAlive)
	}
}
