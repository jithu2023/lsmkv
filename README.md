# lsmkv

[![CI](https://github.com/jithu2023/lsmkv/actions/workflows/ci.yml/badge.svg)](https://github.com/jithu2023/lsmkv/actions/workflows/ci.yml)

A log-structured merge-tree key-value store in Go, written from scratch with no dependencies outside the standard library. It is the same basic design behind LevelDB, RocksDB and Cassandra's storage engine, and it speaks the Redis protocol, so `redis-cli` works against it.

I built it because I used databases every day without really knowing what happens between `INSERT` and the disk. Writing one made me answer the questions I had been skipping. What does "durable" actually mean? What happens if the process dies halfway through writing a file? Why are LSM trees fast for writes, and what do they pay for it on reads?

## What it does

- **Write-ahead log** with a CRC on every record. An acknowledged write survives a crash; a half-written record at the tail is detected and ignored.
- **Memtable** as a skiplist. When full it is frozen and flushed by a background goroutine while new writes go to a fresh one.
- **SSTables**: immutable sorted files with checksummed 4 KB blocks, an in-memory index, and a **bloom filter** per file.
- **Leveled compaction**: L0 is merged into L1 when it has 4 files, and each deeper level is 10x the size of the one above. Tombstones are dropped only when no deeper level could still hold an older value.
- **Atomic batches**: a batch is one log record, so after a crash it is either fully there or not at all.
- **Manifest** listing the live files, replaced with write-tmp, fsync, rename, so it is never half-updated.
- **Backpressure**: if writes outrun the flusher, writers wait instead of growing memory without limit.
- **Redis protocol server** with `GET`, `SET`, `DEL`, `MSET`, `EXISTS`, `PING`, a `RANGE start end [limit]` scan, and pipelining.

## How I tested it

The test I care most about is [`TestCrashRecovery`](lsm/crash_test.go). It starts a writer process, lets it write with `SyncWrites` on, and kills it with **SIGKILL** at a random moment: mid-write, mid-flush or mid-compaction. Then it reopens the database and checks that every key the writer was told had been saved is still there with the right value. It repeats this 8 times on the same data directory.

```
round 0: killed after 762 acked writes, all present; levels [2 7 1 0 0 0 0]
round 3: killed after 4783 acked writes, all present; levels [2 7 48 0 0 0 0]
round 7: killed after 13237 acked writes, all present; levels [1 7 69 78 0 0 0]
```

The other tests:

| Test | What it checks |
|---|---|
| `TestModel` | 30,000 random puts, deletes, gets and reopens against a plain Go map, with tiny file sizes so data moves through flushes and compactions into several levels. Every `Get` and every full `Scan` must match the map |
| `TestTornWALTailIsIgnored` | garbage appended to the log (a torn write) does not break recovery or lose earlier records |
| `TestCorruptTableIsDetected` | a flipped byte inside an SSTable returns `ErrCorrupt` instead of wrong data |
| `TestDeletedKeysStayDeletedThroughCompaction` | deleted keys never come back after their tombstones are compacted away |
| `TestBloomFilterSkipsTables` | 99.25% of lookups for missing keys are answered without reading the disk (0.75% false positives at 10 bits per key) |
| `TestConcurrentReadersAndWriters` | 8 writers and 4 readers at once, under the race detector; no torn values, scans always in order |
| `TestSecondOpenIsRefused` | a second process cannot open the same directory (file lock) |
| `server` tests | the Redis protocol, 1,000 pipelined commands, and inline commands typed into telnet |

All of it runs in CI with `go test -race`.

## Benchmarks

From `go run ./cmd/lsmbench` on a 2-CPU Linux VM: 200,000 keys with 100-byte values. CI reruns it on every push and posts the table in the job summary.

| Workload | Result |
|---|---|
| fill in random order (log flushed to the OS, no fsync) | 373k writes/s, 43 MB/s |
| random reads, 1 goroutine | 226k reads/s, p50 2.7 µs, p99 36 µs |
| range scans of 100 keys | 13k scans/s |
| lookups of missing keys **with** bloom filters | 3.31M lookups/s, 0.007 disk block reads per lookup |
| lookups of missing keys **without** bloom filters | 282k lookups/s, 1.000 disk block reads per lookup |
| writes with fsync on every write | 10k writes/s |
| writes with fsync, in batches of 100 | 397k writes/s |
| write amplification after the fill | 1.83x (7 flushes, 3 compactions) |

The data set fits in the OS page cache, so these read numbers measure the engine's own CPU cost rather than a cold disk.

Two results taught me the most. First, **bloom filters made missing-key lookups 12x faster**, because a filter answers "definitely not here" from memory and the table's block is never read. Second, **an fsync costs about 100 µs** on this machine, so a durable write per call tops out around 10k/s. Putting 100 writes behind one fsync gives roughly 40x the throughput with the same durability guarantee per batch. That is exactly why real databases do group commit.

## Design notes

**Write path.** `Write` appends the encoded batch to the log, then applies it to the memtable. When the memtable passes its size limit, it is frozen, a new log starts, and the background goroutine writes the frozen one to an L0 table. The old log is deleted only after the new table is fsynced and recorded in the manifest. Recovery is therefore always "replay whatever logs still exist".

**Read path.** Memtable, then the frozen memtable, then every L0 file newest first (they can overlap), then at most one file per deeper level, found by binary search on key ranges. Each file checks its key range and bloom filter before touching disk. The tree is read under a short lock; the file reads happen outside it, with reference counts keeping a file open until the last reader is done, even if compaction has already replaced it.

**On-disk table format.**

```
data block | crc32  ...  data block | crc32
index block | crc32      last key, offset and length of each data block
bloom block | crc32      filter over every key in the file
footer (48 bytes)        index offset/len, bloom offset/len, entry count, magic
```

**Compaction.** A single background goroutine does one job at a time, and a pending flush always goes first, so writers never wait behind a long compaction. Deeper levels are compacted one file at a time, round-robin across the key space. Output files are fsynced before the manifest points to them, and input files are deleted only after it does. Any file a crash leaves behind is cleaned up on the next open.

## Running it

```bash
go test ./... -race                       # all tests, including the crash test
go run ./cmd/lsmbench                     # benchmark report

go run ./cmd/lsmkv-server -dir ./data -addr :6380
redis-cli -p 6380 set user:1 alice
redis-cli -p 6380 get user:1
redis-cli -p 6380 range user: user\; 10
```

```go
db, _ := lsm.Open("./data", lsm.Options{SyncWrites: true})
defer db.Close()
db.Put([]byte("user:1"), []byte("alice"))
v, err := db.Get([]byte("user:1"))
db.Scan([]byte("user:"), nil, func(k, v []byte) bool { return true })
```

## Limitations and what I would do next

- **Group commit.** Concurrent writers currently take turns on the log. Batching their fsyncs together is the next big throughput win for durable writes.
- **Snapshots / MVCC.** There are no sequence numbers yet, so a `Scan` sees a consistent view of the files but not a true point-in-time snapshot across concurrent writes.
- **Block cache and compression.** Reads rely on the OS page cache, and blocks are stored uncompressed.
- **Concurrent compactions.** One background goroutine is simple and correct, but large datasets would want parallel compaction on different levels.
- The file lock uses `flock`, so it builds on Linux and macOS, not Windows.
