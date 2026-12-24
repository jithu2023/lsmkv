// Package server exposes an lsm.DB over a subset of the Redis protocol.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"

	"github.com/jithu2023/lsmkv/lsm"
)

// Serve accepts connections until the listener is closed.
func Serve(ln net.Listener, db *lsm.DB) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go handle(conn, db)
	}
}

func handle(conn net.Conn, db *lsm.DB) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		args, err := readCommand(r)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				writeError(w, err.Error())
				w.Flush()
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		quit := execute(w, db, args)
		// Flush only when the client has nothing else queued, so pipelined
		// commands are answered in one write.
		if r.Buffered() == 0 || quit {
			if err := w.Flush(); err != nil || quit {
				return
			}
		}
	}
}

func execute(w *bufio.Writer, db *lsm.DB, args [][]byte) (quit bool) {
	cmd := strings.ToUpper(string(args[0]))
	switch {
	case cmd == "PING" && len(args) == 1:
		w.WriteString("+PONG\r\n")
	case cmd == "PING" && len(args) == 2:
		writeBulk(w, args[1])
	case cmd == "SET" && len(args) == 3:
		if err := db.Put(args[1], args[2]); err != nil {
			writeError(w, err.Error())
		} else {
			w.WriteString("+OK\r\n")
		}
	case cmd == "GET" && len(args) == 2:
		v, err := db.Get(args[1])
		switch {
		case errors.Is(err, lsm.ErrNotFound):
			w.WriteString("$-1\r\n")
		case err != nil:
			writeError(w, err.Error())
		default:
			writeBulk(w, v)
		}
	case (cmd == "DEL" || cmd == "EXISTS") && len(args) >= 2:
		// DEL counts keys that existed, as Redis does. All deletes go in one
		// atomic batch.
		var b lsm.Batch
		n := 0
		for _, k := range args[1:] {
			if _, err := db.Get(k); err == nil {
				n++
			}
			b.Delete(k)
		}
		if cmd == "DEL" {
			if err := db.Write(&b); err != nil {
				writeError(w, err.Error())
				return false
			}
		}
		fmt.Fprintf(w, ":%d\r\n", n)
	case cmd == "MSET" && len(args) >= 3 && len(args)%2 == 1:
		var b lsm.Batch
		for i := 1; i < len(args); i += 2 {
			b.Put(args[i], args[i+1])
		}
		if err := db.Write(&b); err != nil {
			writeError(w, err.Error())
		} else {
			w.WriteString("+OK\r\n")
		}
	case cmd == "RANGE" && (len(args) == 3 || len(args) == 4):
		// RANGE start end [limit]: keys in [start, end), "" means unbounded.
		limit := 100
		if len(args) == 4 {
			l, err := strconv.Atoi(string(args[3]))
			if err != nil || l <= 0 {
				writeError(w, "limit must be a positive integer")
				return false
			}
			limit = l
		}
		var start, end []byte
		if len(args[1]) > 0 {
			start = args[1]
		}
		if len(args[2]) > 0 {
			end = args[2]
		}
		var out [][]byte
		err := db.Scan(start, end, func(k, v []byte) bool {
			out = append(out, k, v)
			return len(out)/2 < limit
		})
		if err != nil {
			writeError(w, err.Error())
			return false
		}
		fmt.Fprintf(w, "*%d\r\n", len(out))
		for _, b := range out {
			writeBulk(w, b)
		}
	case cmd == "QUIT":
		w.WriteString("+OK\r\n")
		return true
	default:
		writeError(w, fmt.Sprintf("unknown command or wrong number of arguments for '%s'", strings.ToLower(cmd)))
	}
	return false
}

// readCommand parses one RESP array of bulk strings, or an inline command
// (space-separated, as typed into telnet).
func readCommand(r *bufio.Reader) ([][]byte, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		var args [][]byte
		for _, f := range strings.Fields(string(line)) {
			args = append(args, []byte(f))
		}
		return args, nil
	}
	n, err := strconv.Atoi(string(line[1:]))
	if err != nil || n < 0 || n > 1<<20 {
		return nil, errors.New("protocol error: bad array length")
	}
	args := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, errors.New("protocol error: expected bulk string")
		}
		size, err := strconv.Atoi(string(hdr[1:]))
		if err != nil || size < 0 || size > 512<<20 {
			return nil, errors.New("protocol error: bad bulk length")
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, buf[:size])
	}
	return args, nil
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	return []byte(strings.TrimRight(string(line), "\r\n")), nil
}

func writeBulk(w *bufio.Writer, b []byte) {
	fmt.Fprintf(w, "$%d\r\n", len(b))
	w.Write(b)
	w.WriteString("\r\n")
}

func writeError(w *bufio.Writer, msg string) {
	w.WriteString("-ERR " + strings.ReplaceAll(msg, "\r\n", " ") + "\r\n")
}
