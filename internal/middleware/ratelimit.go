package middleware

import "golang.org/x/time/rate"

// NewRequestLimiter 构造一个令牌桶，用于“请求级限流”。
// 每个连接持有一个独立的 limiter，按配置的速率与突发容量限制请求频率。
// ratePerSec <= 0 表示不限流。
func NewRequestLimiter(ratePerSec float64, burst int) *rate.Limiter {
	if ratePerSec <= 0 {
		return rate.NewLimiter(rate.Inf, 0)
	}
	if burst <= 0 {
		burst = 1
	}
	return rate.NewLimiter(rate.Limit(ratePerSec), burst)
}
