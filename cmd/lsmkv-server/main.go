// Command lsmkv-server serves the engine over the Redis protocol (RESP2), so
// redis-cli and any Redis client library can talk to it.
//
//	go run ./cmd/lsmkv-server -dir ./data -addr :6380
//	redis-cli -p 6380 set user:1 alice
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/jithu2023/lsmkv/lsm"
	"github.com/jithu2023/lsmkv/server"
)

func main() {
	dir := flag.String("dir", "./data", "data directory")
	addr := flag.String("addr", ":6380", "listen address")
	sync := flag.Bool("sync", false, "fsync the write-ahead log on every write")
	flag.Parse()

	db, err := lsm.Open(*dir, lsm.Options{SyncWrites: *sync})
	if err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("lsmkv listening on %s, data in %s", ln.Addr(), *dir)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		ln.Close()
	}()
	server.Serve(ln, db)
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}
}
