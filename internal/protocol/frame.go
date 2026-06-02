package protocol

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/golang/protobuf/proto"

	"grpc-protocol-demo/internal/pb"
)

// 协议层错误，调用方可用 errors.Is 判定并返回对应的错误响应。
var (
	ErrFrameTooLarge   = errors.New("协议帧超过最大包大小限制")
	ErrBadMagic        = errors.New("魔数校验失败")
	ErrBadVersion      = errors.New("协议版本不支持")
	ErrChecksumMismatch = errors.New("CRC32 校验失败")
)

// BuildEnvelope 根据业务字节构造一个完整的协议信封：
// 压缩 -> 计算 CRC32 -> 填充魔数/版本等元信息。
func BuildEnvelope(msgType pb.MessageType, reqID, traceID string, comp pb.CompressionType, business []byte) (*pb.Envelope, error) {
	payload, err := Compress(comp, business)
	if err != nil {
		return nil, err
	}
	return &pb.Envelope{
		Magic:       Magic,
		Version:     Version,
		Type:        msgType,
		ReqId:       reqID,
		TraceId:     traceID,
		Compression: comp,
		Payload:     payload,
		Crc32:       checksum(payload),
	}, nil
}

// ExtractPayload 校验 CRC32 后解压出原始业务字节。
func ExtractPayload(env *pb.Envelope) ([]byte, error) {
	if checksum(env.Payload) != env.Crc32 {
		return nil, ErrChecksumMismatch
	}
	return Decompress(env.Compression, env.Payload)
}

// WriteFrame 把信封编码为帧并写入 w。
// 注意：本函数不做并发保护，调用方必须保证同一连接同一时刻只有一个 goroutine 调用，
// 这正是“避免多个 goroutine 同时写 conn”的约束所在（由上层写协程串行化）。
func WriteFrame(w io.Writer, env *pb.Envelope, maxBytes int) error {
	body, err := proto.Marshal(env)
	if err != nil {
		return fmt.Errorf("编码信封失败: %w", err)
	}
	if maxBytes > 0 && len(body) > maxBytes {
		return fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, len(body), maxBytes)
	}
	var header [lengthPrefixBytes]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(body)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	return nil
}

// ReadFrame 从 r 读取一帧并解码、校验魔数与版本。
// 返回的 ErrFrameTooLarge/ErrBadMagic/ErrBadVersion 由上层决定是否回错或断连。
func ReadFrame(r *bufio.Reader, maxBytes int) (*pb.Envelope, error) {
	var header [lengthPrefixBytes]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint32(header[:]))
	if maxBytes > 0 && n > maxBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, n, maxBytes)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	env := new(pb.Envelope)
	if err := proto.Unmarshal(body, env); err != nil {
		return nil, fmt.Errorf("解码信封失败: %w", err)
	}
	if env.Magic != Magic {
		return nil, ErrBadMagic
	}
	if env.Version != Version {
		return nil, ErrBadVersion
	}
	return env, nil
}
