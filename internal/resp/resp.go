// Package resp implements a minimal but spec-correct RESP2/RESP3 codec for
// proxy use. It supports inline commands and multi-bulk arrays on read,
// and produces RESP2 replies on write (which is the lowest common
// denominator clients always understand).
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Command is a parsed client command. Args[0] is the command name, the
// remaining args are payload. Args are immutable views into the parser's
// buffer; copy them out if you need to retain across reads.
type Command struct {
	Args [][]byte
}

// Name returns the upper-case command name (Args[0]).
func (c *Command) Name() string {
	if len(c.Args) == 0 {
		return ""
	}
	return strings.ToUpper(string(c.Args[0]))
}

// Arg returns Args[i] as string, or empty if out of range.
func (c *Command) Arg(i int) string {
	if i < 0 || i >= len(c.Args) {
		return ""
	}
	return string(c.Args[i])
}

// ArgBytes returns the raw byte slice of Args[i].
func (c *Command) ArgBytes(i int) []byte {
	if i < 0 || i >= len(c.Args) {
		return nil
	}
	return c.Args[i]
}

// Reader reads RESP requests from a bufio.Reader.
type Reader struct {
	br *bufio.Reader
}

func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, 16<<10)}
}

var (
	ErrProtocol = errors.New("resp: protocol error")
)

// ReadCommand reads exactly one client command. Supports both multi-bulk
// (`*N\r\n$L\r\n...`) and inline commands (`PING\r\n`).
func (r *Reader) ReadCommand() (*Command, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, ErrProtocol
	}
	if line[0] != '*' {
		// Inline command, e.g. "PING\r\n" or "SET key value\r\n".
		return parseInline(line), nil
	}
	n, err := strconv.Atoi(string(line[1:]))
	if err != nil || n < 1 {
		return nil, fmt.Errorf("%w: bad multi-bulk count", ErrProtocol)
	}
	args := make([][]byte, n)
	for i := 0; i < n; i++ {
		head, err := r.readLine()
		if err != nil {
			return nil, err
		}
		if len(head) == 0 || head[0] != '$' {
			return nil, fmt.Errorf("%w: expected bulk string", ErrProtocol)
		}
		l, err := strconv.Atoi(string(head[1:]))
		if err != nil || l < 0 {
			return nil, fmt.Errorf("%w: bad bulk length", ErrProtocol)
		}
		buf := make([]byte, l)
		if _, err := io.ReadFull(r.br, buf); err != nil {
			return nil, err
		}
		// trailing \r\n
		if _, err := r.br.Discard(2); err != nil {
			return nil, err
		}
		args[i] = buf
	}
	return &Command{Args: args}, nil
}

// readLine reads up to (and consumes) the next CRLF, returning the line
// without the CRLF.
func (r *Reader) readLine() ([]byte, error) {
	line, err := r.br.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, fmt.Errorf("%w: missing CRLF", ErrProtocol)
	}
	return line[:len(line)-2], nil
}

func parseInline(line []byte) *Command {
	parts := strings.Fields(string(line))
	args := make([][]byte, len(parts))
	for i, p := range parts {
		args[i] = []byte(p)
	}
	return &Command{Args: args}
}

// =====================================================================
// Writer
// =====================================================================

// Writer encodes RESP replies. Methods are intentionally small and
// independent so PostHooks / passthrough can mix-and-match.
type Writer struct {
	bw *bufio.Writer
}

func NewWriter(w io.Writer) *Writer {
	return &Writer{bw: bufio.NewWriterSize(w, 16<<10)}
}

func (w *Writer) Flush() error { return w.bw.Flush() }

func (w *Writer) WriteSimpleString(s string) error {
	if _, err := w.bw.WriteString("+"); err != nil {
		return err
	}
	if _, err := w.bw.WriteString(s); err != nil {
		return err
	}
	_, err := w.bw.WriteString("\r\n")
	return err
}

func (w *Writer) WriteError(s string) error {
	if _, err := w.bw.WriteString("-"); err != nil {
		return err
	}
	if _, err := w.bw.WriteString(s); err != nil {
		return err
	}
	_, err := w.bw.WriteString("\r\n")
	return err
}

func (w *Writer) WriteInt(n int64) error {
	_, err := fmt.Fprintf(w.bw, ":%d\r\n", n)
	return err
}

func (w *Writer) WriteBulkString(b []byte) error {
	if b == nil {
		return w.WriteNullBulk()
	}
	if _, err := fmt.Fprintf(w.bw, "$%d\r\n", len(b)); err != nil {
		return err
	}
	if _, err := w.bw.Write(b); err != nil {
		return err
	}
	_, err := w.bw.WriteString("\r\n")
	return err
}

func (w *Writer) WriteNullBulk() error {
	_, err := w.bw.WriteString("$-1\r\n")
	return err
}

func (w *Writer) WriteArrayHeader(n int) error {
	_, err := fmt.Fprintf(w.bw, "*%d\r\n", n)
	return err
}

func (w *Writer) WriteNullArray() error {
	_, err := w.bw.WriteString("*-1\r\n")
	return err
}

// WriteRaw writes a pre-encoded RESP frame, used for passthrough.
func (w *Writer) WriteRaw(b []byte) error {
	_, err := w.bw.Write(b)
	return err
}

// EncodeCommand serialises a command as a multi-bulk array (used to
// re-emit a parsed command to a backend connection).
func EncodeCommand(args ...[]byte) []byte {
	var buf strings.Builder
	fmt.Fprintf(&buf, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&buf, "$%d\r\n", len(a))
		buf.Write(a)
		buf.WriteString("\r\n")
	}
	return []byte(buf.String())
}

// EncodeStrings is a convenience wrapper for string args.
func EncodeStrings(args ...string) []byte {
	bs := make([][]byte, len(args))
	for i, a := range args {
		bs[i] = []byte(a)
	}
	return EncodeCommand(bs...)
}
