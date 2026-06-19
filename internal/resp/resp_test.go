package resp

import (
	"bytes"
	"strings"
	"testing"
)

func TestReadMultiBulk(t *testing.T) {
	in := "*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"
	r := NewReader(strings.NewReader(in))
	c, err := r.ReadCommand()
	if err != nil {
		t.Fatal(err)
	}
	if c.Name() != "SET" || c.Arg(1) != "foo" || c.Arg(2) != "bar" {
		t.Fatalf("unexpected: %+v", c)
	}
}

func TestReadInline(t *testing.T) {
	in := "PING\r\n"
	r := NewReader(strings.NewReader(in))
	c, err := r.ReadCommand()
	if err != nil {
		t.Fatal(err)
	}
	if c.Name() != "PING" {
		t.Fatalf("unexpected: %+v", c)
	}
}

func TestWriter(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	if err := w.WriteSimpleString("OK"); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteError("ERR x"); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteInt(42); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBulkString([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteNullBulk(); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := "+OK\r\n-ERR x\r\n:42\r\n$5\r\nhello\r\n$-1\r\n"
	if buf.String() != want {
		t.Fatalf("got %q want %q", buf.String(), want)
	}
}

func TestEncodeCommand(t *testing.T) {
	got := string(EncodeStrings("SET", "k", "v"))
	want := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}
