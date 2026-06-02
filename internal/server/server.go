// Package server 实现自定义 TCP 协议的服务端：TLS、连接级限流、IP 黑名单、
// 读写协程分离、worker pool、心跳、超时、请求级限流、指标日志追踪与优雅下线。
package server

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"grpc-protocol-demo/internal/config"
	"grpc-protocol-demo/internal/middleware"
)

// serverDeps 是传递给每条连接的共享依赖。
type serverDeps struct {
	cfg     config.ServerConfig
	log     *slog.Logger
	metrics *middleware.Metrics
	pool    *WorkerPool
	handler Handler
	auth    *middleware.Authenticator
}

// Server 是协议服务端。
type Server struct {
	cfg       config.ServerConfig
	log       *slog.Logger
	metrics   *middleware.Metrics
	pool      *WorkerPool
	handler   Handler
	auth      *middleware.Authenticator
	blacklist *middleware.Blacklist

	sem     chan struct{}  // 连接级限流：容量为 MaxConns 的信号量。
	connsWG sync.WaitGroup // 跟踪在途连接，用于优雅下线。

	ln          net.Listener
	metricsHTTP *http.Server
}

// New 构造服务端实例。handler 为业务处理器，nil 时使用 EchoHandler。
func New(cfg config.ServerConfig, handler Handler, log *slog.Logger) *Server {
	if handler == nil {
		handler = EchoHandler()
	}
	if log == nil {
		log = middleware.NewLogger(slog.LevelInfo)
	}
	return &Server{
		cfg:       cfg,
		log:       log,
		metrics:   middleware.NewMetrics(),
		pool:      NewWorkerPool(cfg.WorkerPoolSize, cfg.WorkerQueueLen),
		handler:   handler,
		auth:      middleware.NewAuthenticator(cfg.AuthToken),
		blacklist: middleware.NewBlacklist(cfg.IPBlacklist),
		sem:       make(chan struct{}, cfg.MaxConns),
	}
}

// listen 根据是否配置证书决定使用 TLS 还是明文 TCP。
func (s *Server) listen() (net.Listener, error) {
	if s.cfg.TLSCertFile != "" && s.cfg.TLSKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
		if err != nil {
			return nil, err
		}
		tlsCfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		s.log.Info("启用 TLS 监听", "addr", s.cfg.ListenAddr)
		return tls.Listen("tcp", s.cfg.ListenAddr, tlsCfg)
	}
	s.log.Info("启用明文 TCP 监听", "addr", s.cfg.ListenAddr)
	return net.Listen("tcp", s.cfg.ListenAddr)
}

// Run 启动服务端并阻塞，直到 ctx 取消后完成优雅下线。
func (s *Server) Run(ctx context.Context) error {
	ln, err := s.listen()
	if err != nil {
		return err
	}
	s.ln = ln
	s.serveMetrics()

	// 连接级上下文：drain 超时后用它强制关闭仍在处理的连接。
	connCtx, cancelConns := context.WithCancel(context.Background())
	defer cancelConns()

	go func() {
		<-ctx.Done()
		s.log.Info("收到关闭信号，停止接受新连接")
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break // 正常关闭。
			}
			s.log.Warn("Accept 失败", "err", err)
			continue
		}
		s.acceptConn(connCtx, conn)
	}

	s.drain(cancelConns)
	return nil
}

// acceptConn 在真正处理前做 IP 黑名单与连接级限流判断。
func (s *Server) acceptConn(ctx context.Context, conn net.Conn) {
	remote := conn.RemoteAddr().String()
	s.metrics.ConnsTotal.Inc()

	if s.blacklist.Blocked(remote) {
		s.metrics.ConnsRejected.WithLabelValues("blacklist").Inc()
		s.log.Warn("命中 IP 黑名单，拒绝连接", "remote", remote)
		_ = conn.Close()
		return
	}

	// 连接级限流：信号量已满则直接拒绝，保护服务端资源。
	select {
	case s.sem <- struct{}{}:
	default:
		s.metrics.ConnsRejected.WithLabelValues("limit").Inc()
		s.log.Warn("达到最大连接数，拒绝连接", "remote", remote)
		_ = conn.Close()
		return
	}

	s.connsWG.Add(1)
	go func() {
		defer s.connsWG.Done()
		defer func() { <-s.sem }()
		c := newConnection(conn, serverDeps{
			cfg: s.cfg, log: s.log, metrics: s.metrics,
			pool: s.pool, handler: s.handler, auth: s.auth,
		})
		c.serve(ctx)
	}()
}

// drain 实现优雅下线：等待在途连接在 DrainTimeout 内自然结束，
// 超时则强制关闭，最后停止 worker pool。
func (s *Server) drain(cancelConns context.CancelFunc) {
	s.log.Info("开始优雅下线", "timeout", s.cfg.DrainTimeout)
	done := make(chan struct{})
	go func() {
		s.connsWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.log.Info("所有连接已正常结束")
	case <-time.After(s.cfg.DrainTimeout):
		s.log.Warn("优雅下线超时，强制关闭剩余连接")
		cancelConns()
		<-done
	}

	s.pool.Stop()
	if s.metricsHTTP != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.metricsHTTP.Shutdown(shutdownCtx)
	}
	s.log.Info("服务端已下线")
}

// serveMetrics 启动 Prometheus 指标 HTTP 服务。
func (s *Server) serveMetrics() {
	if s.cfg.MetricsAddr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", s.metrics.Handler())
	s.metricsHTTP = &http.Server{Addr: s.cfg.MetricsAddr, Handler: mux}
	go func() {
		s.log.Info("Prometheus 指标已暴露", "addr", s.cfg.MetricsAddr, "path", "/metrics")
		if err := s.metricsHTTP.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.log.Warn("指标服务退出", "err", err)
		}
	}()
}
