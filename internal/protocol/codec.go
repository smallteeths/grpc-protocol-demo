package protocol

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/golang/snappy"

	"grpc-protocol-demo/internal/pb"
)

// Compress 按指定压缩方式压缩业务字节。
func Compress(c pb.CompressionType, raw []byte) ([]byte, error) {
	switch c {
	case pb.CompressionType_COMPRESSION_TYPE_NONE:
		return raw, nil
	case pb.CompressionType_COMPRESSION_TYPE_GZIP:
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		if _, err := zw.Write(raw); err != nil {
			return nil, fmt.Errorf("gzip 压缩失败: %w", err)
		}
		if err := zw.Close(); err != nil {
			return nil, fmt.Errorf("gzip 关闭失败: %w", err)
		}
		return buf.Bytes(), nil
	case pb.CompressionType_COMPRESSION_TYPE_SNAPPY:
		return snappy.Encode(nil, raw), nil
	default:
		return nil, fmt.Errorf("未知压缩方式: %d", c)
	}
}

// Decompress 按指定压缩方式解压业务字节。
func Decompress(c pb.CompressionType, data []byte) ([]byte, error) {
	switch c {
	case pb.CompressionType_COMPRESSION_TYPE_NONE:
		return data, nil
	case pb.CompressionType_COMPRESSION_TYPE_GZIP:
		zr, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("gzip 解压初始化失败: %w", err)
		}
		defer zr.Close()
		out, err := io.ReadAll(zr)
		if err != nil {
			return nil, fmt.Errorf("gzip 解压失败: %w", err)
		}
		return out, nil
	case pb.CompressionType_COMPRESSION_TYPE_SNAPPY:
		out, err := snappy.Decode(nil, data)
		if err != nil {
			return nil, fmt.Errorf("snappy 解压失败: %w", err)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("未知压缩方式: %d", c)
	}
}

// ParseCompression 把字符串配置转成枚举。
func ParseCompression(name string) pb.CompressionType {
	switch name {
	case "gzip":
		return pb.CompressionType_COMPRESSION_TYPE_GZIP
	case "snappy":
		return pb.CompressionType_COMPRESSION_TYPE_SNAPPY
	default:
		return pb.CompressionType_COMPRESSION_TYPE_NONE
	}
}

// checksum 计算 CRC32（IEEE）。
func checksum(b []byte) uint32 {
	return crc32.ChecksumIEEE(b)
}
