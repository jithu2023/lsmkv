package server

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/jithu2023/lsmkv/lsm"
)

func startServer(t *testing.T) (*bufio.ReadWriter, func()) {
	t.Helper()
	db, err := lsm.Open(t.TempDir(), lsm.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go Serve(ln, db)
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	return rw, func() { conn.Close(); ln.Close(); db.Close() }
}

// send writes a command the way redis-cli does: an array of bulk strings.
func send(rw *bufio.ReadWriter, args ...string) {
	fmt.Fprintf(rw, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(rw, "$%d\r\n%s\r\n", len(a), a)
	}
	rw.Flush()
}

func reply(t *testing.T, rw *bufio.ReadWriter) string {
	t.Helper()
	line, err := rw.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	line = strings.TrimRight(line, "\r\n")
	switch line[0] {
	case '$':
		if line == "$-1" {
			return "(nil)"
		}
		v, _ := rw.ReadString('\n')
		return strings.TrimRight(v, "\r\n")
	case '*':
		var n int
		fmt.Sscanf(line, "*%d", &n)
		var parts []string
		for i := 0; i < n; i++ {
			parts = append(parts, reply(t, rw))
		}
		return "[" + strings.Join(parts, " ") + "]"
	}
	return line
}

func TestRESP(t *testing.T) {
	rw, stop := startServer(t)
	defer stop()
	steps := []struct {
		cmd  []string
		want string
	}{
		{[]string{"PING"}, "+PONG"},
		{[]string{"SET", "user:1", "alice"}, "+OK"},
		{[]string{"GET", "user:1"}, "alice"},
		{[]string{"GET", "user:2"}, "(nil)"},
		{[]string{"MSET", "user:2", "bob", "user:3", "carol"}, "+OK"},
		{[]string{"RANGE", "user:", "user;", "10"}, "[user:1 alice user:2 bob user:3 carol]"},
		{[]string{"EXISTS", "user:2", "user:9"}, ":1"},
		{[]string{"DEL", "user:1", "user:9"}, ":1"},
		{[]string{"GET", "user:1"}, "(nil)"},
		{[]string{"SET", "only-key"}, "-ERR unknown command or wrong number of arguments for 'set'"},
		{[]string{"SET", "", "x"}, "-ERR lsm: empty key"},
	}
	for _, s := range steps {
		send(rw, s.cmd...)
		if got := reply(t, rw); got != s.want {
			t.Fatalf("%v: got %q, want %q", s.cmd, got, s.want)
		}
	}
}

func TestPipelinedAndInlineCommands(t *testing.T) {
	rw, stop := startServer(t)
	defer stop()
	// 1,000 pipelined SETs in one write, then read all the replies.
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(rw, "*3\r\n$3\r\nSET\r\n$%d\r\nk%d\r\n$1\r\nv\r\n", len(fmt.Sprint(i))+1, i)
	}
	rw.Flush()
	for i := 0; i < 1000; i++ {
		if got := reply(t, rw); got != "+OK" {
			t.Fatalf("pipelined reply %d: %q", i, got)
		}
	}
	rw.WriteString("GET k999\r\n") // inline form, as typed in telnet
	rw.Flush()
	if got := reply(t, rw); got != "v" {
		t.Fatalf("inline GET: %q", got)
	}
}
