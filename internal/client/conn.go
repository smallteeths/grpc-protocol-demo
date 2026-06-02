// Package client 实现自定义 TCP 协议的客户端：连接超时、读写超时、心跳、
// ReqID 映射、并发请求、自动重连、连接池、压缩与 Token 鉴权。
package client

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/google/uuid"

	"grpc-protocol-demo/internal/config"
	"grpc-protocol-demo/internal/middleware"
	"grpc-protocol-demo/internal/pb"
	"grpc-protocol-demo/internal/protocol"
)

const authOperation = "__auth__"

// 客户端错误。
var (
	ErrConnClosed     = errors.New("连接已关闭")
	ErrRequestTimeout = errors.New("请求超时")
	ErrServerError    = errors.New("服务端返回错误")
)

// clientConn 表示一条到服务端的物理连接。
// 它同样做读写协程分离：所有写都经 writeCh 串行交给唯一写协程；
// 读协程负责按 ReqID 把响应投递给对应的等待者。
type clientConn struct {
	raw  net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
	cfg  config.ClientConfig
	comp pb.CompressionType
	log  *slog.Logger

	writeCh chan *pb.Envelope

	mu      sync.Mutex
	pending map[string]chan *pb.Envelope // ReqID -> 响应通道，支撑并发请求。

	closeOnce sync.Once
	dead      chan struct{}
}

// dial 建立一条连接：处理连接超时、TLS、并完成 Token 鉴权握手。
func dial(cfg config.ClientConfig, log *slog.Logger) (*clientConn, error) {
	raw, err := dialRaw(cfg)
	if err != nil {
		return nil, err
	}
	c := &clientConn{
		raw:     raw,
		br:      bufio.NewReaderSize(raw, 16<<10),
		bw:      bufio.NewWriterSize(raw, 16<<10),
		cfg:     cfg,
		comp:    protocol.ParseCompression(cfg.Compression),
		log:     log,
		writeCh: make(chan *pb.Envelope, 256),
		pending: make(map[string]chan *pb.Envelope),
		dead:    make(chan struct{}),
	}
	go c.writeLoop()
	go c.readLoop()

	if cfg.AuthToken != "" {
		if err := c.authenticate(); err != nil {
			c.close()
			return nil, err
		}
	}
	go c.heartbeatLoop()
	return c, nil
}

// dialRaw 完成 TCP / TLS 拨号，受连接超时约束。
func dialRaw(cfg config.ClientConfig) (net.Conn, error) {
	d := &net.Dialer{Timeout: cfg.DialTimeout}
	if !cfg.TLSEnable {
		return d.Dial("tcp", cfg.ServerAddr)
	}
	tlsCfg := &tls.Config{
		ServerName:         cfg.TLSServerName,
		InsecureSkipVerify: cfg.TLSInsecureSkip,
		MinVersion:         tls.VersionTLS12,
	}
	if cfg.TLSCACertFile != "" {
		pem, err := os.ReadFile(cfg.TLSCACertFile)
		if err != nil {
			return nil, fmt.Errorf("读取 CA 证书失败: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("解析 CA 证书失败")
		}
		tlsCfg.RootCAs = pool
	}
	return tls.DialWithDialer(d, "tcp", cfg.ServerAddr, tlsCfg)
}

// authenticate 发送鉴权握手帧并等待结果。
func (c *clientConn) authenticate() error {
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.RequestTimeout)
	defer cancel()
	resp, err := c.do(ctx, pb.MessageType_MESSAGE_TYPE_REQUEST, authOperation, []byte(c.cfg.AuthToken))
	if err != nil {
		return fmt.Errorf("鉴权失败: %w", err)
	}
	if resp.Type == pb.MessageType_MESSAGE_TYPE_ERROR {
		return errors.New("鉴权被拒绝")
	}
	return nil
}

// Request 发送业务请求并等待响应，是并发安全的。
func (c *clientConn) Request(ctx context.Context, op string, data []byte) ([]byte, error) {
	resp, err := c.do(ctx, pb.MessageType_MESSAGE_TYPE_REQUEST, op, data)
	if err != nil {
		return nil, err
	}
	payload, err := protocol.ExtractPayload(resp)
	if err != nil {
		return nil, err
	}
	if resp.Type == pb.MessageType_MESSAGE_TYPE_ERROR {
		var ep pb.ErrorPayload
		_ = proto.Unmarshal(payload, &ep)
		return nil, fmt.Errorf("%w: code=%d msg=%s", ErrServerError, ep.Code, ep.Message)
	}
	var bp pb.BusinessPayload
	if len(payload) > 0 {
		if err := proto.Unmarshal(payload, &bp); err != nil {
			return nil, err
		}
	}
	return bp.Data, nil
}

// do 是底层请求原语：生成 ReqID 与 TraceID，登记等待通道，发送后等待响应。
func (c *clientConn) do(ctx context.Context, t pb.MessageType, op string, data []byte) (*pb.Envelope, error) {
	business := &pb.BusinessPayload{Operation: op, Data: data}
	raw, err := proto.Marshal(business)
	if err != nil {
		return nil, err
	}
	reqID := uuid.NewString()
	traceID := middleware.NewTraceID()
	env, err := protocol.BuildEnvelope(t, reqID, traceID, c.comp, raw)
	if err != nil {
		return nil, err
	}

	respCh := make(chan *pb.Envelope, 1)
	c.mu.Lock()
	c.pending[reqID] = respCh
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, reqID)
		c.mu.Unlock()
	}()

	if err := c.enqueue(env); err != nil {
		return nil, err
	}

	// 请求超时：基于 ctx 或配置的 RequestTimeout。
	timer := time.NewTimer(c.cfg.RequestTimeout)
	defer timer.Stop()
	select {
	case resp := <-respCh:
		return resp, nil
	case <-timer.C:
		return nil, ErrRequestTimeout
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.dead:
		return nil, ErrConnClosed
	}
}

// enqueue 把信封交给唯一写协程。
func (c *clientConn) enqueue(env *pb.Envelope) error {
	select {
	case <-c.dead:
		return ErrConnClosed
	case c.writeCh <- env:
		return nil
	}
}

// writeLoop 是唯一写协程，串行写出，杜绝并发写 conn。
func (c *clientConn) writeLoop() {
	for {
		select {
		case <-c.dead:
			return
		case env := <-c.writeCh:
			_ = c.raw.SetWriteDeadline(time.Now().Add(c.cfg.WriteTimeout))
			if err := protocol.WriteFrame(c.bw, env, c.cfg.MaxFrameBytes); err != nil {
				c.log.Warn("客户端写帧失败", "err", err)
				c.close()
				return
			}
			if err := c.bw.Flush(); err != nil {
				c.log.Warn("客户端刷新失败", "err", err)
				c.close()
				return
			}
		}
	}
}

// readLoop 是读协程：读取响应并按 ReqID 投递给等待者。
func (c *clientConn) readLoop() {
	defer c.close()
	for {
		_ = c.raw.SetReadDeadline(time.Now().Add(c.cfg.ReadTimeout))
		env, err := protocol.ReadFrame(c.br, c.cfg.MaxFrameBytes)
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				c.log.Debug("客户端读结束", "err", err)
			}
			return
		}
		c.mu.Lock()
		ch, ok := c.pending[env.ReqId]
		c.mu.Unlock()
		if ok {
			ch <- env
		}
	}
}

// heartbeatLoop 周期性发送心跳，维持连接并触发空闲超时刷新。
func (c *clientConn) heartbeatLoop() {
	ticker := time.NewTicker(c.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.dead:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), c.cfg.RequestTimeout)
			if _, err := c.do(ctx, pb.MessageType_MESSAGE_TYPE_HEARTBEAT, "", nil); err != nil {
				c.log.Debug("心跳失败", "err", err)
			}
			cancel()
		}
	}
}

// isDead 报告连接是否已失效。
func (c *clientConn) isDead() bool {
	select {
	case <-c.dead:
		return true
	default:
		return false
	}
}

// close 关闭连接并唤醒所有等待者。
func (c *clientConn) close() {
	c.closeOnce.Do(func() {
		close(c.dead)
		_ = c.raw.Close()
	})
}
