package mastergory

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/pierrec/lz4/v4"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	// ExtTypeLz4BlockArray is MessagePack-CSharp's Lz4BlockArray extension type (98).
	ExtTypeLz4BlockArray int8 = 98
	// ExtTypeLz4Block is MessagePack-CSharp's Lz4Block extension type (99).
	ExtTypeLz4Block int8 = 99

	// DefaultLz4ChunkSize matches MessagePack-CSharp's 64 KiB block chunking for Lz4BlockArray.
	DefaultLz4ChunkSize = 64 * 1024

	maxUncompressedSize = 256 << 20 // 256 MiB safety cap
)

// DecompressLz4Ext decompresses a MessagePack-CSharp Lz4Block (ext 99) or Lz4BlockArray (ext 98)
// envelope. Supports both:
//   - Standard MessagePack-CSharp Lz4BlockArray: [ext(98, uncompressedSizes...), bin0, bin1, ...]
//   - Legacy single-ext Lz4BlockArray:           ext(98, [uncompressedSizes...] + bin0 + ...)
//   - Lz4Block:                                  ext(99, uncompressedLen + lz4Block)
//
// If block is not an LZ4 envelope, it is returned unchanged.
func DecompressLz4Ext(block []byte) ([]byte, error) {
	if len(block) == 0 {
		return nil, io.ErrUnexpectedEOF
	}

	// Fast path: MessagePack-CSharp standard Lz4BlockArray is an array whose first element is ext 98.
	if isArrayPrefix(block[0]) {
		out, ok, err := tryDecompressStandardLz4BlockArray(block)
		if err != nil {
			return nil, err
		}
		if ok {
			return out, nil
		}
		return block, nil
	}

	extType, payload, err := ParseMsgPackExt(block)
	if err != nil {
		// Uncompressed MessagePack payload.
		return block, nil
	}

	switch extType {
	case ExtTypeLz4Block:
		return decompressLz4Block(payload)
	case ExtTypeLz4BlockArray:
		return decompressLegacyLz4BlockArray(payload)
	default:
		return block, nil
	}
}

func isArrayPrefix(b byte) bool {
	return (b&0xf0) == 0x90 || b == 0xdc || b == 0xdd
}

func tryDecompressStandardLz4BlockArray(block []byte) ([]byte, bool, error) {
	dec := msgpack.NewDecoder(bytes.NewReader(block))
	arrLen, err := dec.DecodeArrayLen()
	if err != nil || arrLen < 2 {
		return nil, false, nil
	}
	firstElem, err := dec.DecodeRaw()
	if err != nil || len(firstElem) < 2 {
		return nil, false, nil
	}
	extType, extPayload, err := ParseMsgPackExt(firstElem)
	if err != nil || extType != ExtTypeLz4BlockArray {
		return nil, false, nil
	}

	chunkCount := arrLen - 1
	sizeDec := msgpack.NewDecoder(bytes.NewReader(extPayload))
	sizes := make([]int, chunkCount)
	total := 0
	for i := 0; i < chunkCount; i++ {
		sz, err := sizeDec.DecodeInt()
		if err != nil {
			return nil, true, fmt.Errorf("lz4 standard array size %d: %w", i, err)
		}
		if sz < 0 || total+sz > maxUncompressedSize {
			return nil, true, fmt.Errorf("invalid lz4 standard array chunk size %d (total %d)", sz, total)
		}
		sizes[i] = sz
		total += sz
	}

	out := make([]byte, 0, total)
	for i, sz := range sizes {
		bin, err := dec.DecodeBytes()
		if err != nil {
			return nil, true, fmt.Errorf("lz4 standard array chunk %d: %w", i, err)
		}
		chunk := make([]byte, sz)
		n, err := lz4.UncompressBlock(bin, chunk)
		if err != nil {
			return nil, true, fmt.Errorf("lz4 standard array uncompress %d: %w", i, err)
		}
		out = append(out, chunk[:n]...)
	}
	return out, true, nil
}

func decompressLz4Block(payload []byte) ([]byte, error) {
	r := msgpack.NewDecoder(bytes.NewReader(payload))
	uncompressedLen, err := r.DecodeInt64()
	if err != nil {
		// Fallback: raw 4-byte big-endian length header (seen in older builds).
		if len(payload) < 5 {
			return nil, fmt.Errorf("lz4 block too short: %d", len(payload))
		}
		uncompressedLen = int64(int32(binary.BigEndian.Uint32(payload[1:5])))
		payload = payload[5:]
	} else {
		consumed := len(payload) - r.Buffered().(*bytes.Reader).Len()
		payload = payload[consumed:]
	}
	if uncompressedLen < 0 || uncompressedLen > maxUncompressedSize {
		return nil, fmt.Errorf("invalid uncompressed size: %d", uncompressedLen)
	}
	out := make([]byte, uncompressedLen)
	n, err := lz4.UncompressBlock(payload, out)
	if err != nil {
		return nil, fmt.Errorf("lz4 uncompress: %w", err)
	}
	return out[:n], nil
}

func decompressLegacyLz4BlockArray(payload []byte) ([]byte, error) {
	dec := msgpack.NewDecoder(bytes.NewReader(payload))
	count, err := dec.DecodeArrayLen()
	if err != nil {
		return nil, fmt.Errorf("lz4 array lengths: %w", err)
	}
	if count < 0 {
		return nil, fmt.Errorf("invalid lz4 array count: %d", count)
	}
	sizes := make([]int, count)
	total := 0
	for i := 0; i < count; i++ {
		sz, err := dec.DecodeInt()
		if err != nil {
			return nil, fmt.Errorf("lz4 array size %d: %w", i, err)
		}
		if sz < 0 || total+sz > maxUncompressedSize {
			return nil, fmt.Errorf("invalid lz4 array chunk size %d (total %d)", sz, total)
		}
		sizes[i] = sz
		total += sz
	}
	consumed := len(payload) - dec.Buffered().(*bytes.Reader).Len()
	rest := payload[consumed:]
	out := make([]byte, 0, total)
	for i, sz := range sizes {
		sub := msgpack.NewDecoder(bytes.NewReader(rest))
		bin, err := sub.DecodeBytes()
		if err != nil {
			return nil, fmt.Errorf("lz4 array chunk %d: %w", i, err)
		}
		adv := len(rest) - sub.Buffered().(*bytes.Reader).Len()
		rest = rest[adv:]
		chunk := make([]byte, sz)
		n, err := lz4.UncompressBlock(bin, chunk)
		if err != nil {
			return nil, fmt.Errorf("lz4 array uncompress %d: %w", i, err)
		}
		out = append(out, chunk[:n]...)
	}
	return out, nil
}

// CompressLz4Block compresses raw MessagePack bytes into a MessagePack-CSharp
// Lz4Block (ext 99) envelope.
func CompressLz4Block(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return raw, nil
	}

	var comp lz4.Compressor
	dst := make([]byte, lz4.CompressBlockBound(len(raw)))
	n, err := comp.CompressBlock(raw, dst)
	if err != nil {
		return nil, fmt.Errorf("lz4 compress block: %w", err)
	}
	if n == 0 {
		// Incompressible input; fall back to raw bytes.
		return raw, nil
	}

	var payload bytes.Buffer
	enc := msgpack.NewEncoder(&payload)
	if err := enc.EncodeInt(int64(len(raw))); err != nil {
		return nil, err
	}
	payload.Write(dst[:n])

	return EncodeMsgPackExt(ExtTypeLz4Block, payload.Bytes())
}

// CompressLz4BlockArray compresses raw MessagePack bytes into the standard
// MessagePack-CSharp Lz4BlockArray format:
//   [ ext(98, msgpack-int-sequence-of-uncompressed-sizes), bin_chunk_0, ..., bin_chunk_{N-1} ]
func CompressLz4BlockArray(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return raw, nil
	}

	var sizes []int
	var chunks [][]byte
	var comp lz4.Compressor

	for offset := 0; offset < len(raw); offset += DefaultLz4ChunkSize {
		end := offset + DefaultLz4ChunkSize
		if end > len(raw) {
			end = len(raw)
		}
		src := raw[offset:end]
		dst := make([]byte, lz4.CompressBlockBound(len(src)))
		n, err := comp.CompressBlock(src, dst)
		if err != nil {
			return nil, fmt.Errorf("lz4 compress chunk at %d: %w", offset, err)
		}
		if n == 0 {
			// Incompressible block; fall back to raw MessagePack bytes (matching MessagePack-CSharp).
			return raw, nil
		}
		sizes = append(sizes, len(src))
		chunks = append(chunks, dst[:n])
	}

	var sizeBuf bytes.Buffer
	sizeEnc := msgpack.NewEncoder(&sizeBuf)
	for _, sz := range sizes {
		if err := sizeEnc.EncodeInt(int64(sz)); err != nil {
			return nil, err
		}
	}
	extHeader, err := EncodeMsgPackExt(ExtTypeLz4BlockArray, sizeBuf.Bytes())
	if err != nil {
		return nil, err
	}

	var out bytes.Buffer
	outEnc := msgpack.NewEncoder(&out)
	if err := outEnc.EncodeArrayLen(1 + len(chunks)); err != nil {
		return nil, err
	}
	out.Write(extHeader)
	for _, chunk := range chunks {
		if err := outEnc.EncodeBytes(chunk); err != nil {
			return nil, err
		}
	}
	return out.Bytes(), nil
}

// ParseMsgPackExt parses a MessagePack fixext/ext8/ext16/ext32 header and returns its type and payload.
func ParseMsgPackExt(data []byte) (int8, []byte, error) {
	if len(data) < 2 {
		return 0, nil, fmt.Errorf("too short for ext")
	}
	var length int
	var hdr int
	switch data[0] {
	case 0xd4:
		length, hdr = 1, 1
	case 0xd5:
		length, hdr = 2, 1
	case 0xd6:
		length, hdr = 4, 1
	case 0xd7:
		length, hdr = 8, 1
	case 0xd8:
		length, hdr = 16, 1
	case 0xc7: // ext 8
		if len(data) < 3 {
			return 0, nil, io.ErrUnexpectedEOF
		}
		length, hdr = int(data[1]), 2
	case 0xc8: // ext 16
		if len(data) < 4 {
			return 0, nil, io.ErrUnexpectedEOF
		}
		length, hdr = int(binary.BigEndian.Uint16(data[1:3])), 3
	case 0xc9: // ext 32
		if len(data) < 6 {
			return 0, nil, io.ErrUnexpectedEOF
		}
		length, hdr = int(binary.BigEndian.Uint32(data[1:5])), 5
	default:
		return 0, nil, fmt.Errorf("not an ext format: 0x%x", data[0])
	}
	if hdr+1+length > len(data) {
		return 0, nil, io.ErrUnexpectedEOF
	}
	return int8(data[hdr]), data[hdr+1 : hdr+1+length], nil
}

// EncodeMsgPackExt wraps payload in a MessagePack ext8/ext16/ext32 envelope.
func EncodeMsgPackExt(extType int8, payload []byte) ([]byte, error) {
	n := len(payload)
	var out bytes.Buffer
	switch {
	case n <= 0xff:
		out.Grow(3 + n)
		out.WriteByte(0xc7)
		out.WriteByte(byte(n))
	case n <= 0xffff:
		out.Grow(4 + n)
		out.WriteByte(0xc8)
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], uint16(n))
		out.Write(b[:])
	default:
		out.Grow(6 + n)
		out.WriteByte(0xc9)
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], uint32(n))
		out.Write(b[:])
	}
	out.WriteByte(byte(extType))
	out.Write(payload)
	return out.Bytes(), nil
}
