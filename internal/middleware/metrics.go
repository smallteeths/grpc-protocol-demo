// Package middleware 提供可复用的横切能力：Prometheus 指标、结构化日志、
// TraceID、Token 鉴权、IP 黑名单、请求级限流。服务端把它们组合到连接处理流程中。
package middleware

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics 聚合所有 Prometheus 指标，避免全局变量散落各处。
type Metrics struct {
	ConnsActive   prometheus.Gauge
	ConnsTotal    prometheus.Counter
	ConnsRejected *prometheus.CounterVec // 按拒绝原因区分：blacklist/limit/auth。
	Requests      *prometheus.CounterVec // 按消息类型与状态区分。
	ReqDuration   *prometheus.HistogramVec
	RateLimited   prometheus.Counter
	BytesIn       prometheus.Counter
	BytesOut      prometheus.Counter

	reg *prometheus.Registry
}

// NewMetrics 创建并注册全部指标。
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		reg: reg,
		ConnsActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "proto_conns_active", Help: "当前活跃连接数",
		}),
		ConnsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "proto_conns_total", Help: "累计接受的连接数",
		}),
		ConnsRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "proto_conns_rejected_total", Help: "被拒绝的连接数",
		}, []string{"reason"}),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "proto_requests_total", Help: "累计处理的请求数",
		}, []string{"type", "status"}),
		ReqDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "proto_request_duration_seconds",
			Help:    "请求处理耗时",
			Buckets: prometheus.DefBuckets,
		}, []string{"type"}),
		RateLimited: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "proto_requests_ratelimited_total", Help: "被请求级限流拒绝的请求数",
		}),
		BytesIn: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "proto_bytes_in_total", Help: "累计读取字节数",
		}),
		BytesOut: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "proto_bytes_out_total", Help: "累计写出字节数",
		}),
	}
	reg.MustRegister(m.ConnsActive, m.ConnsTotal, m.ConnsRejected, m.Requests,
		m.ReqDuration, m.RateLimited, m.BytesIn, m.BytesOut)
	return m
}

// Handler 返回 /metrics 的 HTTP Handler，供 Prometheus 抓取。
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}
