package client

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"grpc-protocol-demo/internal/config"
	"grpc-protocol-demo/internal/middleware"
)

// ErrNoAvailableConn 表示连接池暂无可用连接。
var ErrNoAvailableConn = errors.New("连接池无可用连接")

// Client 是带连接池与自动重连的协议客户端。
// 池中每个槽位由独立的维护协程负责保活：连接断开后按退避自动重连。
type Client struct {
	cfg config.ClientConfig
	log *slog.Logger

	slots  []*slot
	rr     uint64 // round-robin 计数器。
	closed chan struct{}
	once   sync.Once
}

// slot 是连接池中的一个槽位，始终尝试维持一条可用连接。
type slot struct {
	mu   sync.RWMutex
	conn *clientConn
}

func (s *slot) get() *clientConn {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.conn
}

func (s *slot) set(c *clientConn) {
	s.mu.Lock()
	s.conn = c
	s.mu.Unlock()
}

// New 创建客户端并启动连接池的保活协程。
func New(cfg config.ClientConfig, log *slog.Logger) *Client {
	if log == nil {
		log = middleware.NewLogger(slog.LevelInfo)
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 1
	}
	c := &Client{
		cfg:    cfg,
		log:    log,
		slots:  make([]*slot, cfg.PoolSize),
		closed: make(chan struct{}),
	}
	for i := range c.slots {
		c.slots[i] = &slot{}
		go c.maintain(i)
	}
	return c
}

// maintain 保活单个槽位：断开即重连，重连失败按指数退避重试（自动重连特性）。
func (c *Client) maintain(idx int) {
	backoff := c.cfg.ReconnectMin
	for {
		select {
		case <-c.closed:
			return
		default:
		}

		conn, err := dial(c.cfg, c.log.With("slot", idx))
		if err != nil {
			c.log.Warn("连接失败，准备重连", "slot", idx, "backoff", backoff, "err", err)
			if !c.sleep(backoff) {
				return
			}
			backoff = nextBackoff(backoff, c.cfg.ReconnectMax)
			continue
		}
		c.log.Info("连接已建立", "slot", idx)
		backoff = c.cfg.ReconnectMin
		c.slots[idx].set(conn)

		// 等待连接失效或客户端关闭。
		select {
		case <-conn.dead:
			c.slots[idx].set(nil)
			c.log.Warn("连接断开，触发自动重连", "slot", idx)
		case <-c.closed:
			conn.close()
			return
		}
	}
}

// Request 选择一条可用连接发送请求，支持客户端并发调用。
func (c *Client) Request(ctx context.Context, op string, data []byte) ([]byte, error) {
	conn := c.pick()
	if conn == nil {
		return nil, ErrNoAvailableConn
	}
	return conn.Request(ctx, op, data)
}

// pick 以 round-robin 方式挑选一条存活连接，最多扫描一轮所有槽位。
func (c *Client) pick() *clientConn {
	n := len(c.slots)
	start := int(atomic.AddUint64(&c.rr, 1))
	for i := 0; i < n; i++ {
		s := c.slots[(start+i)%n]
		if conn := s.get(); conn != nil && !conn.isDead() {
			return conn
		}
	}
	return nil
}

// WaitReady 在超时时间内等待至少一条连接就绪，便于启动后立即发请求。
func (c *Client) WaitReady(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.pick() != nil {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

// Close 关闭客户端与池中所有连接。
func (c *Client) Close() {
	c.once.Do(func() {
		close(c.closed)
		for _, s := range c.slots {
			if conn := s.get(); conn != nil {
				conn.close()
			}
		}
	})
}

func (c *Client) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-c.closed:
		return false
	}
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max {
		return max
	}
	return next
}
