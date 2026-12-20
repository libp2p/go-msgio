package msgio

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/multiformats/go-varint"
)

func TestVarintReadWrite(t *testing.T) {
	buf := bytes.NewBuffer(nil)
	writer := NewVarintWriter(buf)
	reader := NewVarintReader(buf)
	SubtestReadWrite(t, writer, reader)
}

func TestVarintReadWriteMsg(t *testing.T) {
	buf := bytes.NewBuffer(nil)
	writer := NewVarintWriter(buf)
	reader := NewVarintReader(buf)
	SubtestReadWriteMsg(t, writer, reader)
}

func TestVarintReadWriteMsgSync(t *testing.T) {
	buf := bytes.NewBuffer(nil)
	writer := NewVarintWriter(buf)
	reader := NewVarintReader(buf)
	SubtestReadWriteMsgSync(t, writer, reader)
}

func TestVarintWrite(t *testing.T) {
	SubtestVarintWrite(t, []byte("hello world"))
	SubtestVarintWrite(t, []byte("hello world hello world hello world"))
	SubtestVarintWrite(t, make([]byte, 1<<20))
	SubtestVarintWrite(t, []byte(""))
}

func SubtestVarintWrite(t *testing.T, msg []byte) {
	buf := bytes.NewBuffer(nil)
	writer := NewVarintWriter(buf)

	if err := writer.WriteMsg(msg); err != nil {
		t.Fatal(err)
	}

	bb := buf.Bytes()

	sbr := simpleByteReader{R: buf}
	length, err := varint.ReadUvarint(&sbr)
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("checking varint is %d", len(msg))
	if int(length) != len(msg) {
		t.Fatalf("incorrect varint: %d != %d", length, len(msg))
	}

	lbuf := make([]byte, binary.MaxVarintLen64)
	n := varint.PutUvarint(lbuf, length)

	bblen := int(length) + n
	t.Logf("checking wrote (%d + %d) bytes", length, n)
	if len(bb) != bblen {
		t.Fatalf("wrote incorrect number of bytes: %d != %d", len(bb), bblen)
	}
}

func TestVarintReadClose(t *testing.T) {
	r, w := io.Pipe()
	writer := NewVarintWriter(w)
	reader := NewVarintReader(r)
	SubtestReadClose(t, writer, reader)
}

func TestVarintWriteClose(t *testing.T) {
	r, w := io.Pipe()
	writer := NewVarintWriter(w)
	reader := NewVarintReader(r)
	SubtestWriteClose(t, writer, reader)
}

func TestVarintReaderPartialRead(t *testing.T) {
	// Frame claims 10 bytes, but only 3 bytes are available.
	var buf bytes.Buffer
	buf.Write([]byte{10, 'a', 'b', 'c'})

	r := NewVarintReader(&buf)
	out := make([]byte, 10)
	n, err := r.Read(out)
	if err != io.ErrUnexpectedEOF {
		t.Fatalf("expected io.ErrUnexpectedEOF, got %v", err)
	}
	if n != 3 {
		t.Fatalf("expected 3 bytes read, got %d", n)
	}

	var buf2 bytes.Buffer
	buf2.Write([]byte{10, 'x', 'y', 'z'})
	r2 := NewVarintReader(&buf2)
	msg, err := r2.ReadMsg()
	if err != io.ErrUnexpectedEOF {
		t.Fatalf("expected io.ErrUnexpectedEOF from ReadMsg, got %v", err)
	}
	if len(msg) != 3 {
		t.Fatalf("expected ReadMsg len 3, got %d", len(msg))
	}
}
