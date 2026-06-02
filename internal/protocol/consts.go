// Package protocol 定义自定义 TCP 二进制协议的帧格式、编解码与校验。
//
// 帧格式（大端）：
//
//	+-----------------+--------------------------------+
//	| length (4 bytes)| Envelope (protobuf 编码)        |
//	+-----------------+--------------------------------+
//
// length 仅描述后面 Envelope 的字节数，用于做最大包大小限制与粘包/拆包处理。
// 魔数、版本、消息类型、ReqID、TraceID、压缩方式、CRC32 都作为 Envelope 的字段，
// 在解码后逐项校验。
package protocol

const (
	// Magic 魔数：用于快速识别是否为本协议的包，过滤掉错连的端口扫描等流量。
	Magic uint32 = 0x47505444 // "GPTD"

	// Version 当前协议版本：服务端会拒绝不认识的版本。
	Version uint32 = 1

	// lengthPrefixBytes 帧长度前缀占用的字节数。
	lengthPrefixBytes = 4
)
