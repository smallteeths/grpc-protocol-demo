package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/golang/protobuf/proto"
	"golang.org/x/time/rate"

	"grpc-protocol-demo/internal/config"
	"grpc-protocol-demo/internal/middleware"
	"grpc-protocol-demo/internal/pb"
	"grpc-protocol-demo/internal/protocol"
)

// authOperation 是鉴权握手帧使用的操作名。
const authOperation = "__auth__"

// connection 表示一条被服务端接管的客户端连接。
// 它把“读协程”和“写协程”彻底分离：读协程只负责解析与派发，
// 所有写操作都通过 writeCh 串行交给唯一的写协程，
// 从而保证“避免多个 goroutine 同时写 conn”。
type connection struct {
	raw     net.Conn
	br      *bufio.Reader
	bw      *bufio.Writer
	cfg     config.ServerConfig
	log     *slog.Logger
	metrics *middleware.Metrics
	pool    *WorkerPool
	handler Handler
	auth    *middleware.Authenticator
	limiter *rate.Limiter

	writeCh   chan *pb.Envelope
	inflight  sync.WaitGroup // 在途的业务任务，确保下线时把响应写完。
	closeOnce sync.Once
}

func newConnection(c net.Conn, deps serverDeps) *connection {
	return &connection{
		raw:     c,
		br:      bufio.NewReaderSize(c, 16<<10),
		bw:      bufio.NewWriterSize(c, 16<<10),
		cfg:     deps.cfg,
		log:     deps.log.With("remote", c.RemoteAddr().String()),
		metrics: deps.metrics,
		pool:    deps.pool,
		handler: deps.handler,
		auth:    deps.auth,
		limiter: middleware.NewRequestLimiter(deps.cfg.RequestRatePerSec, deps.cfg.RequestBurst),
		writeCh: make(chan *pb.Envelope, 256),
	}
}

// serve 是连接的主循环，由 server 的 accept 协程为每条连接各调用一次。
func (c *connection) serve(ctx context.Context) {
	c.metrics.ConnsActive.Inc()
	defer c.metrics.ConnsActive.Dec()
	defer c.close()

	// ctx 取消（优雅下线/关闭）时主动断开连接，让阻塞的读尽快返回。
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = c.raw.SetReadDeadline(time.Now().Add(-time.Second))
		case <-stop:
		}
	}()

	// 启动唯一的写协程。
	writeDone := make(chan struct{})
	go c.writeLoop(writeDone)

	// 鉴权握手（Token 鉴权）。
	if c.auth.Enabled() {
		if !c.handshake() {
			c.metrics.ConnsRejected.WithLabelValues("auth").Inc()
			c.finishWrites(writeDone)
			return
		}
	}

	c.readLoop(ctx)
	c.finishWrites(writeDone)
}

// finishWrites 等待在途业务任务写完响应，再关闭写通道并等待写协程退出。
func (c *connection) finishWrites(writeDone chan struct{}) {
	c.inflight.Wait()
	close(c.writeCh)
	<-writeDone
}

// handshake 处理鉴权：要求第一帧是带 token 的鉴权请求。
func (c *connection) handshake() bool {
	_ = c.raw.SetReadDeadline(time.Now().Add(c.cfg.ReadTimeout))
	env, err := protocol.ReadFrame(c.br, c.cfg.MaxFrameBytes)
	if err != nil {
		c.log.Warn("鉴权握手读取失败", "err", err)
		return false
	}
	op, data, perr := decodeBusiness(env)
	if perr != nil || op != authOperation || !c.auth.Verify(string(data)) {
		c.enqueue(buildError(env, ErrCodeUnauthorized, "鉴权失败"))
		c.log.Warn("Token 鉴权失败")
		return false
	}
	// 回复鉴权成功。
	ack, _ := protocol.BuildEnvelope(pb.MessageType_MESSAGE_TYPE_RESPONSE,
		env.ReqId, env.TraceId, pb.CompressionType_COMPRESSION_TYPE_NONE, nil)
	c.enqueue(ack)
	c.log.Info("鉴权成功")
	return true
}

// readLoop 是读协程：循环读取帧、做协议校验、按类型派发。
func (c *connection) readLoop(ctx context.Context) {
	for {
		// 空闲超时：在每次读之前刷新读截止时间，超时（含无心跳）即断开。
		_ = c.raw.SetReadDeadline(time.Now().Add(c.cfg.IdleTimeout))
		env, err := protocol.ReadFrame(c.br, c.cfg.MaxFrameBytes)
		if err != nil {
			c.handleReadError(err)
			return
		}
		select {
		case <-ctx.Done():
			return
		default:
		}
		c.dispatch(env)
	}
}

// handleReadError 区分正常关闭、协议错误与超时，输出对应日志并回错。
func (c *connection) handleReadError(err error) {
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, net.ErrClosed):
		c.log.Debug("连接关闭")
	case errors.Is(err, protocol.ErrFrameTooLarge):
		c.enqueue(buildError(nil, ErrCodeBadRequest, "超过最大包大小"))
		c.log.Warn("包过大", "err", err)
	case errors.Is(err, protocol.ErrBadMagic):
		c.log.Warn("魔数校验失败，疑似非法流量")
	case errors.Is(err, protocol.ErrBadVersion):
		c.enqueue(buildError(nil, ErrCodeBadRequest, "协议版本不支持"))
	default:
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			c.log.Debug("读超时/空闲超时，断开连接")
		} else {
			c.log.Warn("读取失败", "err", err)
		}
	}
}

// dispatch 按消息类型路由。
func (c *connection) dispatch(env *pb.Envelope) {
	switch env.Type {
	case pb.MessageType_MESSAGE_TYPE_HEARTBEAT:
		if ack, err := buildHeartbeatAck(env); err == nil {
			c.enqueue(ack)
		}
	case pb.MessageType_MESSAGE_TYPE_REQUEST:
		c.handleRequest(env)
	default:
		c.enqueue(buildError(env, ErrCodeBadRequest, "不支持的消息类型"))
	}
}

// handleRequest 做请求级限流，并把业务处理交给 worker pool。
func (c *connection) handleRequest(env *pb.Envelope) {
	if !c.limiter.Allow() {
		c.metrics.RateLimited.Inc()
		c.metrics.Requests.WithLabelValues("request", "ratelimited").Inc()
		c.enqueue(buildError(env, ErrCodeRateLimited, "请求级限流"))
		return
	}
	c.inflight.Add(1)
	ok := c.pool.Submit(func() {
		defer c.inflight.Done()
		c.process(env)
	})
	if !ok {
		c.inflight.Done()
		c.metrics.Requests.WithLabelValues("request", "busy").Inc()
		c.enqueue(buildError(env, ErrCodeBusy, "服务繁忙"))
	}
}

// process 在 worker 协程中执行：解压、校验、调业务、回包，并记录指标。
func (c *connection) process(env *pb.Envelope) {
	start := time.Now()
	defer func() {
		c.metrics.ReqDuration.WithLabelValues("request").Observe(time.Since(start).Seconds())
	}()

	op, data, err := decodeBusiness(env)
	if err != nil {
		c.metrics.Requests.WithLabelValues("request", "bad_request").Inc()
		c.enqueue(buildError(env, ErrCodeBadRequest, "解码失败: "+err.Error()))
		return
	}
	respData, err := c.handler.Handle(op, data)
	if err != nil {
		c.metrics.Requests.WithLabelValues("request", "error").Inc()
		c.enqueue(buildError(env, ErrCodeInternal, err.Error()))
		return
	}
	resp, err := buildResponse(env, respData)
	if err != nil {
		c.metrics.Requests.WithLabelValues("request", "error").Inc()
		c.enqueue(buildError(env, ErrCodeInternal, err.Error()))
		return
	}
	c.metrics.Requests.WithLabelValues("request", "ok").Inc()
	c.log.Debug("处理请求", "trace_id", env.TraceId, "req_id", env.ReqId, "op", op)
	c.enqueue(resp)
}

// enqueue 把响应交给写协程。done 关闭后丢弃，避免阻塞。
func (c *connection) enqueue(env *pb.Envelope) {
	if env == nil {
		return
	}
	defer func() { _ = recover() }() // 写通道已关闭时安全丢弃。
	select {
	case c.writeCh <- env:
	default:
		// 通道满，阻塞等待但仍受写协程消费速度约束。
		c.writeCh <- env
	}
}

// writeLoop 是唯一的写协程：串行地把信封写到连接，杜绝并发写。
func (c *connection) writeLoop(done chan struct{}) {
	defer close(done)
	dead := false
	for env := range c.writeCh {
		if dead {
			continue // 连接已坏，继续排空通道，避免上游阻塞。
		}
		_ = c.raw.SetWriteDeadline(time.Now().Add(c.cfg.WriteTimeout))
		if err := protocol.WriteFrame(c.bw, env, c.cfg.MaxFrameBytes); err != nil {
			c.log.Warn("写帧失败", "err", err)
			dead = true
			c.close()
			continue
		}
		if err := c.bw.Flush(); err != nil {
			c.log.Warn("刷新写缓冲失败", "err", err)
			dead = true
			c.close()
		}
	}
}

func (c *connection) close() {
	c.closeOnce.Do(func() { _ = c.raw.Close() })
}

// decodeBusiness 校验 CRC、解压并解码出业务操作名与数据。
func decodeBusiness(env *pb.Envelope) (string, []byte, error) {
	raw, err := protocol.ExtractPayload(env)
	if err != nil {
		return "", nil, err
	}
	if len(raw) == 0 {
		return "", nil, nil
	}
	var bp pb.BusinessPayload
	if err := proto.Unmarshal(raw, &bp); err != nil {
		return "", nil, err
	}
	return bp.Operation, bp.Data, nil
}
