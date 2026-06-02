package server

import (
	"github.com/golang/protobuf/proto"

	"grpc-protocol-demo/internal/pb"
	"grpc-protocol-demo/internal/protocol"
)

// 错误码：服务端在错误响应中回填，客户端据此判断失败原因。
const (
	ErrCodeBadRequest   uint32 = 400 // 包格式错误 / 解码失败。
	ErrCodeUnauthorized uint32 = 401 // Token 鉴权失败。
	ErrCodeRateLimited  uint32 = 429 // 请求级限流触发。
	ErrCodeBusy         uint32 = 503 // worker pool 队列已满。
	ErrCodeInternal     uint32 = 500 // 业务处理内部错误。
)

// Handler 是业务处理入口：输入解压后的业务请求字节，返回业务响应字节。
// 真实项目在这里做路由与业务逻辑；本 demo 用 Echo 演示。
type Handler interface {
	Handle(op string, data []byte) (respData []byte, err error)
}

// HandlerFunc 让普通函数也能当 Handler 用。
type HandlerFunc func(op string, data []byte) ([]byte, error)

// Handle 实现 Handler 接口。
func (f HandlerFunc) Handle(op string, data []byte) ([]byte, error) { return f(op, data) }

// EchoHandler 是演示用处理器：把请求数据原样返回，并在操作名前加 "echo:"。
func EchoHandler() Handler {
	return HandlerFunc(func(op string, data []byte) ([]byte, error) {
		return data, nil
	})
}

// buildResponse 根据请求信封构造一个业务响应信封（沿用同一 ReqID/TraceID/压缩方式）。
func buildResponse(req *pb.Envelope, respData []byte) (*pb.Envelope, error) {
	business := &pb.BusinessPayload{Operation: "response", Data: respData}
	raw, err := proto.Marshal(business)
	if err != nil {
		return nil, err
	}
	return protocol.BuildEnvelope(pb.MessageType_MESSAGE_TYPE_RESPONSE,
		req.ReqId, req.TraceId, req.Compression, raw)
}

// buildError 构造错误响应信封，回填错误码与错误信息（错误响应特性）。
func buildError(req *pb.Envelope, code uint32, msg string) *pb.Envelope {
	reqID, traceID, comp := "", "", pb.CompressionType_COMPRESSION_TYPE_NONE
	if req != nil {
		reqID, traceID, comp = req.ReqId, req.TraceId, req.Compression
	}
	ep := &pb.ErrorPayload{Code: code, Message: msg}
	raw, _ := proto.Marshal(ep)
	// 出错时即便压缩失败也尽力返回，忽略压缩错误回退到 none。
	env, err := protocol.BuildEnvelope(pb.MessageType_MESSAGE_TYPE_ERROR, reqID, traceID, comp, raw)
	if err != nil {
		env, _ = protocol.BuildEnvelope(pb.MessageType_MESSAGE_TYPE_ERROR, reqID, traceID,
			pb.CompressionType_COMPRESSION_TYPE_NONE, raw)
	}
	return env
}

// buildHeartbeatAck 构造心跳响应。
func buildHeartbeatAck(req *pb.Envelope) (*pb.Envelope, error) {
	return protocol.BuildEnvelope(pb.MessageType_MESSAGE_TYPE_HEARTBEAT,
		req.ReqId, req.TraceId, pb.CompressionType_COMPRESSION_TYPE_NONE, nil)
}
