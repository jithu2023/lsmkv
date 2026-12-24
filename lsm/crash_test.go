package lsm

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestCrashRecovery kills a writer process with SIGKILL at random moments
// (mid-write, mid-flush, mid-compaction) and checks after every crash that each
// write the process acknowledged is still there with the right value.
//
// The child re-runs this test binary in "writer" mode. It writes keys in order
// with SyncWrites on and prints "ack N" only after Put(N) has returned, so an
// acked key is one a real client would have been told was saved.
func TestCrashRecovery(t *testing.T) {
	if dir := os.Getenv("LSM_CRASH_DIR"); dir != "" {
		crashWriter(dir)
		return
	}
	if testing.Short() {
		t.Skip("spawns processes")
	}
	dir := t.TempDir()
	next := 0
	rounds := 8
	for round := 0; round < rounds; round++ {
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashRecovery$", "-test.count=1")
		cmd.Env = append(os.Environ(), "LSM_CRASH_DIR="+dir, "LSM_CRASH_START="+strconv.Itoa(next))
		out, err := cmd.StdoutPipe()
		must(t, err)
		must(t, cmd.Start())

		acked := next - 1
		lines := make(chan int)
		go func() {
			sc := bufio.NewScanner(out)
			for sc.Scan() {
				if n, ok := strings.CutPrefix(sc.Text(), "ack "); ok {
					v, _ := strconv.Atoi(n)
					lines <- v
				}
			}
			close(lines)
		}()
		deadline := time.After(time.Duration(150+round*60) * time.Millisecond)
	read:
		for {
			select {
			case n, ok := <-lines:
				if !ok {
					break read
				}
				acked = n
			case <-deadline:
				cmd.Process.Signal(syscall.SIGKILL)
				for n := range lines { // drain acks already written to the pipe
					acked = n
				}
				break read
			}
		}
		cmd.Wait()

		db, err := Open(dir, tiny())
		if err != nil {
			t.Fatalf("round %d: reopen after SIGKILL failed: %v", round, err)
		}
		for i := 0; i <= acked; i++ {
			got, err := db.Get(key(i))
			if err != nil || string(got) != string(value(i)) {
				t.Fatalf("round %d: acknowledged key %d lost after crash (got %q, %v)", round, i, got, err)
			}
		}
		// The write in flight when the process died may or may not have made
		// it; either way the next writer continues after the last durable key.
		next = acked + 1
		for {
			if _, err := db.Get(key(next)); err != nil {
				break
			}
			next++
		}
		s := db.Stats()
		t.Logf("round %d: killed after %d acked writes, all present; levels %v", round, acked+1, s.TablesPerLevel)
		must(t, db.Close())
	}
}

func crashWriter(dir string) {
	start, _ := strconv.Atoi(os.Getenv("LSM_CRASH_START"))
	opts := tiny()
	opts.SyncWrites = true
	db, err := Open(dir, opts)
	if err != nil {
		fmt.Println("open failed:", err)
		os.Exit(2)
	}
	for i := start; ; i++ {
		if err := db.Put(key(i), value(i)); err != nil {
			fmt.Println("put failed:", err)
			os.Exit(2)
		}
		fmt.Printf("ack %d\n", i)
	}
}
