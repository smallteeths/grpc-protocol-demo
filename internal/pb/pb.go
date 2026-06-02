// Package pb 是根据 api/protocol.proto 手写的最小 Protobuf/gRPC 绑定。
// 本机未安装 protoc 时项目也能直接运行；安装 protoc 后可用 README 中命令重新生成。
package pb

import (
	context "context"
	fmt "fmt"

	proto "github.com/golang/protobuf/proto"
	grpc "google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"
)

// MessageType 定义业务消息类型，用于服务端按类型解析和路由。
type MessageType int32

const (
	MessageType_MESSAGE_TYPE_UNSPECIFIED MessageType = 0
	MessageType_MESSAGE_TYPE_HEARTBEAT   MessageType = 1
	MessageType_MESSAGE_TYPE_REQUEST     MessageType = 2
	MessageType_MESSAGE_TYPE_RESPONSE    MessageType = 3
	MessageType_MESSAGE_TYPE_ERROR       MessageType = 4
)

// CompressionType 定义协议压缩方式，客户端和服务端按该字段解压 payload。
type CompressionType int32

const (
	CompressionType_COMPRESSION_TYPE_NONE   CompressionType = 0
	CompressionType_COMPRESSION_TYPE_GZIP   CompressionType = 1
	CompressionType_COMPRESSION_TYPE_SNAPPY CompressionType = 2
)

// Envelope 是每个请求/响应的协议信封，负责 ReqID、TraceID、版本、魔数、CRC 等元信息。
type Envelope struct {
	Magic       uint32          `protobuf:"varint,1,opt,name=magic,proto3" json:"magic,omitempty"`               // 魔数校验，快速识别非法包或错误协议。
	Version     uint32          `protobuf:"varint,2,opt,name=version,proto3" json:"version,omitempty"`           // 版本校验，用于协议升级时拒绝不兼容请求。
	Type        MessageType     `protobuf:"varint,3,opt,name=type,proto3,enum=protocol.v1.MessageType" json:"type,omitempty"` // 消息类型。
	ReqId       string          `protobuf:"bytes,4,opt,name=req_id,json=reqId,proto3" json:"req_id,omitempty"`   // 请求响应 ReqID 映射。
	TraceId     string          `protobuf:"bytes,5,opt,name=trace_id,json=traceId,proto3" json:"trace_id,omitempty"` // 链路追踪 TraceID。
	Compression CompressionType `protobuf:"varint,6,opt,name=compression,proto3,enum=protocol.v1.CompressionType" json:"compression,omitempty"` // 协议压缩方式。
	Payload     []byte          `protobuf:"bytes,7,opt,name=payload,proto3" json:"payload,omitempty"`            // Protobuf 序列化后的业务载荷。
	Crc32       uint32          `protobuf:"varint,8,opt,name=crc32,proto3" json:"crc32,omitempty"`               // CRC32 校验。
}

func (m *Envelope) Reset()         { *m = Envelope{} }
func (m *Envelope) String() string { return proto.CompactTextString(m) }
func (*Envelope) ProtoMessage()    {}

// BatchRequest 批量承载多个协议包，满足批量生产协议和高吞吐调用。
type BatchRequest struct {
	Items []*Envelope `protobuf:"bytes,1,rep,name=items,proto3" json:"items,omitempty"` // 批量请求包列表。
}

func (m *BatchRequest) Reset()         { *m = BatchRequest{} }
func (m *BatchRequest) String() string { return proto.CompactTextString(m) }
func (*BatchRequest) ProtoMessage()    {}

// BatchResponse 与 BatchRequest 一一映射，按 ReqID 返回每个请求的处理结果。
type BatchResponse struct {
	Items []*Envelope `protobuf:"bytes,1,rep,name=items,proto3" json:"items,omitempty"` // 批量响应包列表。
}

func (m *BatchResponse) Reset()         { *m = BatchResponse{} }
func (m *BatchResponse) String() string { return proto.CompactTextString(m) }
func (*BatchResponse) ProtoMessage()    {}

// BusinessPayload 是示例业务载荷，真实项目可替换为自己的业务 proto。
type BusinessPayload struct {
	Operation string `protobuf:"bytes,1,opt,name=operation,proto3" json:"operation,omitempty"` // 操作名。
	Data      []byte `protobuf:"bytes,2,opt,name=data,proto3" json:"data,omitempty"`           // 业务数据。
}

func (m *BusinessPayload) Reset()         { *m = BusinessPayload{} }
func (m *BusinessPayload) String() string { return proto.CompactTextString(m) }
func (*BusinessPayload) ProtoMessage()    {}

// ErrorPayload 是标准错误响应载荷。
type ErrorPayload struct {
	Code    uint32 `protobuf:"varint,1,opt,name=code,proto3" json:"code,omitempty"` // 错误码。
	Message string `protobuf:"bytes,2,opt,name=message,proto3" json:"message,omitempty"` // 错误信息。
}

func (m *ErrorPayload) Reset()         { *m = ErrorPayload{} }
func (m *ErrorPayload) String() string { return proto.CompactTextString(m) }
func (*ErrorPayload) ProtoMessage()    {}

func init() {
	proto.RegisterType((*Envelope)(nil), "protocol.v1.Envelope")
	proto.RegisterType((*BatchRequest)(nil), "protocol.v1.BatchRequest")
	proto.RegisterType((*BatchResponse)(nil), "protocol.v1.BatchResponse")
	proto.RegisterType((*BusinessPayload)(nil), "protocol.v1.BusinessPayload")
	proto.RegisterType((*ErrorPayload)(nil), "protocol.v1.ErrorPayload")
}

// ProtocolGatewayClient 是 gRPC 客户端接口。
type ProtocolGatewayClient interface {
	ProcessBatch(ctx context.Context, in *BatchRequest, opts ...grpc.CallOption) (*BatchResponse, error)
	Heartbeat(ctx context.Context, in *Envelope, opts ...grpc.CallOption) (*Envelope, error)
}

type protocolGatewayClient struct {
	cc grpc.ClientConnInterface
}

func NewProtocolGatewayClient(cc grpc.ClientConnInterface) ProtocolGatewayClient {
	return &protocolGatewayClient{cc}
}

func (c *protocolGatewayClient) ProcessBatch(ctx context.Context, in *BatchRequest, opts ...grpc.CallOption) (*BatchResponse, error) {
	out := new(BatchResponse)
	err := c.cc.Invoke(ctx, "/protocol.v1.ProtocolGateway/ProcessBatch", in, out, opts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *protocolGatewayClient) Heartbeat(ctx context.Context, in *Envelope, opts ...grpc.CallOption) (*Envelope, error) {
	out := new(Envelope)
	err := c.cc.Invoke(ctx, "/protocol.v1.ProtocolGateway/Heartbeat", in, out, opts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ProtocolGatewayServer 是 gRPC 服务端接口。
type ProtocolGatewayServer interface {
	ProcessBatch(context.Context, *BatchRequest) (*BatchResponse, error)
	Heartbeat(context.Context, *Envelope) (*Envelope, error)
}

// UnimplementedProtocolGatewayServer 让新增 RPC 时服务端有明确的未实现错误。
type UnimplementedProtocolGatewayServer struct{}

func (*UnimplementedProtocolGatewayServer) ProcessBatch(context.Context, *BatchRequest) (*BatchResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ProcessBatch not implemented")
}

func (*UnimplementedProtocolGatewayServer) Heartbeat(context.Context, *Envelope) (*Envelope, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Heartbeat not implemented")
}

func RegisterProtocolGatewayServer(s grpc.ServiceRegistrar, srv ProtocolGatewayServer) {
	s.RegisterService(&ProtocolGateway_ServiceDesc, srv)
}

func _ProtocolGateway_ProcessBatch_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(BatchRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ProtocolGatewayServer).ProcessBatch(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/protocol.v1.ProtocolGateway/ProcessBatch"}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ProtocolGatewayServer).ProcessBatch(ctx, req.(*BatchRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _ProtocolGateway_Heartbeat_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(Envelope)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ProtocolGatewayServer).Heartbeat(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/protocol.v1.ProtocolGateway/Heartbeat"}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ProtocolGatewayServer).Heartbeat(ctx, req.(*Envelope))
	}
	return interceptor(ctx, in, info, handler)
}

// ProtocolGateway_ServiceDesc 描述 gRPC 服务和方法。
var ProtocolGateway_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "protocol.v1.ProtocolGateway",
	HandlerType: (*ProtocolGatewayServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "ProcessBatch", Handler: _ProtocolGateway_ProcessBatch_Handler},
		{MethodName: "Heartbeat", Handler: _ProtocolGateway_Heartbeat_Handler},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "api/protocol.proto",
}

func (x MessageType) String() string {
	return fmt.Sprintf("MessageType(%d)", x)
}

func (x CompressionType) String() string {
	return fmt.Sprintf("CompressionType(%d)", x)
}
