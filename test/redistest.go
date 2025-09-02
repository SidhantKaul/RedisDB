package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

// Toggle this to true to print raw incoming bytes for debugging
const debugRaw = false

// --- RESP encoder ---
func ToRESP(line string) []byte {
	parts := strings.Fields(line)
	var b bytes.Buffer
	b.WriteString(fmt.Sprintf("*%d\r\n", len(parts)))
	for _, p := range parts {
		b.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(p), p))
	}
	return b.Bytes()
}

// --- RESP parser ---
type RESPValue struct {
	Type  byte
	Str   string
	Int   int64
	Array []*RESPValue
	Nil   bool
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) >= 2 && line[len(line)-2] == '\r' {
		return line[:len(line)-2], nil
	}
	return strings.TrimRight(line, "\r\n"), nil
}

func ParseRESP(r *bufio.Reader) (*RESPValue, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	switch prefix {
	case '+':
		s, err := readLine(r)
		if err != nil {
			return nil, err
		}
		return &RESPValue{Type: '+', Str: s}, nil
	case '-':
		s, err := readLine(r)
		if err != nil {
			return nil, err
		}
		return &RESPValue{Type: '-', Str: s}, nil
	case ':':
		s, err := readLine(r)
		if err != nil {
			return nil, err
		}
		i, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, err
		}
		return &RESPValue{Type: ':', Int: i, Str: s}, nil
	case '$':
		sz, err := readLine(r)
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(sz)
		if err != nil {
			return nil, err
		}
		if n == -1 {
			return &RESPValue{Type: '$', Nil: true}, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		if buf[len(buf)-2] != '\r' || buf[len(buf)-1] != '\n' {
			return nil, errors.New("bulk string not terminated by CRLF")
		}
		return &RESPValue{Type: '$', Str: string(buf[:n])}, nil
	case '*':
		sz, err := readLine(r)
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(sz)
		if err != nil {
			return nil, err
		}
		if n == -1 {
			return &RESPValue{Type: '*', Nil: true}, nil
		}
		arr := make([]*RESPValue, 0, n)
		for i := 0; i < n; i++ {
			v, err := ParseRESP(r)
			if err != nil {
				return nil, err
			}
			arr = append(arr, v)
		}
		return &RESPValue{Type: '*', Array: arr}, nil
	default:
		return nil, fmt.Errorf("unknown RESP prefix: %q", prefix)
	}
}

func RESPToOneLine(v *RESPValue) string {
	if v == nil {
		return ""
	}
	switch v.Type {
	case '+':
		return v.Str
	case '-':
		return "ERR: " + v.Str
	case ':':
		return strconv.FormatInt(v.Int, 10)
	case '$':
		if v.Nil {
			return "(nil)"
		}
		return v.Str
	case '*':
		if v.Nil {
			return "(nil)"
		}
		parts := make([]string, len(v.Array))
		for i, e := range v.Array {
			parts[i] = RESPToOneLine(e)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	default:
		return "(unknown)"
	}
}

func prettyPubSub(v *RESPValue) string {
	if v == nil || v.Type != '*' || v.Nil || len(v.Array) < 1 {
		return RESPToOneLine(v)
	}
	typ := ""
	if v.Array[0].Type == '$' || v.Array[0].Type == '+' {
		typ = v.Array[0].Str
	}
	switch typ {
	case "message":
		ch := RESPToOneLine(v.Array[1])
		payload := RESPToOneLine(v.Array[2])
		return fmt.Sprintf("PUBMSG [%s] %s", ch, payload)
	case "pmessage":
		pat := RESPToOneLine(v.Array[1])
		ch := RESPToOneLine(v.Array[2])
		payload := RESPToOneLine(v.Array[3])
		return fmt.Sprintf("PPUB [%s -> %s] %s", pat, ch, payload)
	case "subscribe", "unsubscribe":
		ch := RESPToOneLine(v.Array[1])
		count := RESPToOneLine(v.Array[2])
		return fmt.Sprintf("%s %s (%s subs)", typ, ch, count)
	default:
		return RESPToOneLine(v)
	}
}

func main() {
	addr := "localhost:6379"
	if len(os.Args) > 1 {
		addr = os.Args[1]
	}

	// connect
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect failed: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	// disable Nagle for low-latency small writes
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
		// optional: increase write buffer or other socket options here
	}

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	// goroutine: always read from server
	go func() {
		// if debugRaw is true, also show raw bytes as they arrive
		for {
			if debugRaw {
				// non-destructive peek of available data (debug only)
				conn.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
				buf := make([]byte, 4096)
				n, _ := reader.Read(buf)
				_ = conn.SetReadDeadline(time.Time{})
				if n > 0 {
					fmt.Printf("[RAW %d bytes] %q\n", n, buf[:n])
					// we must push bytes back into reader — easiest is to create a new reader
					// but that's complicated; so debugRaw mode is only for a quick one-time check
				}
			}

			val, err := ParseRESP(reader)
			if err != nil {
				if err == io.EOF {
					fmt.Println("server closed connection")
					os.Exit(0)
				}
				fmt.Fprintf(os.Stderr, "read/parse error: %v\n", err)
				os.Exit(1)
			}

			// pretty print pub/sub frames specially
			fmt.Println("---- incoming ----")
			fmt.Println(prettyPubSub(val))
			fmt.Println("------------------")
		}
	}()

	// main loop: read stdin and send commands
	stdin := bufio.NewScanner(os.Stdin)
	fmt.Println("Connected to", addr)
	fmt.Println("Type: SUB <channel>, UNSUB <channel>, PUB <channel> <msg>, or normal commands")
	for {
		fmt.Print("> ")
		if !stdin.Scan() {
			break
		}
		line := strings.TrimSpace(stdin.Text())
		if line == "" {
			continue
		}
		if strings.EqualFold(line, "quit") || strings.EqualFold(line, "q") {
			fmt.Println("bye")
			return
		}

		out := ToRESP(line)
		if _, err := writer.Write(out); err != nil {
			fmt.Fprintf(os.Stderr, "write error: %v\n", err)
			return
		}
		// FLUSH every command; critical so server receives immediately
		if err := writer.Flush(); err != nil {
			fmt.Fprintf(os.Stderr, "flush error: %v\n", err)
			return
		}

		// small backoff so terminal prompt remains responsive; not required
		time.Sleep(5 * time.Millisecond)
	}
}
