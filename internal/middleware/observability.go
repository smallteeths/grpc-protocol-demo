package middleware

import (
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"os"
)

// NewLogger 构造一个结构化（JSON）日志器，便于被日志采集系统解析。
func NewLogger(level slog.Level) *slog.Logger {
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	return slog.New(h)
}

// NewTraceID 生成一个 16 字节十六进制的链路追踪 ID。
// 客户端在发起请求时生成，并通过 Envelope.trace_id 透传给服务端，
// 服务端在日志与指标中带上它，从而把一次调用在多端串起来。
func NewTraceID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
