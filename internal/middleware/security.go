package middleware

import (
	"crypto/subtle"
	"net"
)

// Authenticator 负责 Token 鉴权。空 token 表示关闭鉴权。
type Authenticator struct {
	token string
}

// NewAuthenticator 构造鉴权器。
func NewAuthenticator(token string) *Authenticator {
	return &Authenticator{token: token}
}

// Enabled 表示是否开启鉴权。
func (a *Authenticator) Enabled() bool { return a.token != "" }

// Verify 使用恒定时间比较，避免时序侧信道泄露 token。
func (a *Authenticator) Verify(got string) bool {
	if a.token == "" {
		return true
	}
	return subtle.ConstantTimeCompare([]byte(a.token), []byte(got)) == 1
}

// Blacklist 维护 IP 黑名单，支持单个 IP 与 CIDR 网段。
type Blacklist struct {
	ips  map[string]struct{}
	nets []*net.IPNet
}

// NewBlacklist 从配置字符串列表构造黑名单。无法解析的条目按精确 IP 字符串匹配。
func NewBlacklist(entries []string) *Blacklist {
	bl := &Blacklist{ips: make(map[string]struct{})}
	for _, e := range entries {
		if _, ipnet, err := net.ParseCIDR(e); err == nil {
			bl.nets = append(bl.nets, ipnet)
			continue
		}
		bl.ips[e] = struct{}{}
	}
	return bl
}

// Blocked 判断给定的远端地址是否命中黑名单。
func (b *Blacklist) Blocked(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	if _, ok := b.ips[host]; ok {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	for _, n := range b.nets {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}
