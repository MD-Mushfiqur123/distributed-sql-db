package lsm

import (
	"encoding/binary"
	"testing"
)

func benchDB(b *testing.B, mutate func(*Options)) *DB {
	b.Helper()
	opts := DefaultOptions(b.TempDir())
	if mutate != nil {
		mutate(&opts)
	}
	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	return db
}

func BenchmarkDBWrite(b *testing.B) {
	db := benchDB(b, nil)
	key := make([]byte, 8)
	val := make([]byte, 100)
	b.SetBytes(int64(8 + len(val)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i))
		if err := db.Put(key, val); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDBWriteSync(b *testing.B) {
	db := benchDB(b, func(o *Options) { o.Sync = true })
	key := make([]byte, 8)
	val := make([]byte, 100)
	b.SetBytes(int64(8 + len(val)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i))
		if err := db.Put(key, val); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDBReadHit(b *testing.B) {
	db := benchDB(b, func(o *Options) { o.MemTableBytes = 64 << 10 })
	key := make([]byte, 8)
	val := make([]byte, 100)
	n := 50000
	for i := 0; i < n; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i))
		if err := db.Put(key, val); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i%n))
		if _, ok, err := db.Get(key); err != nil || !ok {
			b.Fatalf("get: ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkDBReadMiss(b *testing.B) {
	db := benchDB(b, func(o *Options) { o.MemTableBytes = 64 << 10 })
	key := make([]byte, 8)
	val := make([]byte, 100)
	for i := 0; i < 50000; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i))
		if err := db.Put(key, val); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key, uint64(1<<40|uint64(i)))
		if _, ok, err := db.Get(key); err != nil || ok {
			b.Fatalf("phantom read: ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkDBConcurrentWrite(b *testing.B) {
	benchmarkConcurrent(b, false)
}

func BenchmarkDBConcurrentWriteSync(b *testing.B) {
	benchmarkConcurrent(b, true)
}

func benchmarkConcurrent(b *testing.B, sync bool) {
	db := benchDB(b, func(o *Options) { o.Sync = sync })
	val := make([]byte, 100)
	b.SetBytes(int64(8 + len(val)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, 8)
		seq := uint64(0)
		for pb.Next() {
			seq++
			binary.LittleEndian.PutUint64(buf, seq)
			if err := db.Put(buf, val); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkDBOverwriteChurn(b *testing.B) {
	db := benchDB(b, func(o *Options) { o.MemTableBytes = 256 << 10; o.L0CompactionTrigger = 4 })
	key := make([]byte, 8)
	val := make([]byte, 100)
	n := 20000
	for i := 0; i < n; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i))
		if err := db.Put(key, val); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i%n))
		if err := db.Put(key, val); err != nil {
			b.Fatal(err)
		}
	}
	if _, _, _, comp := db.Stats(); comp.Invocations == 0 {
		b.Fatal("expected compactions during churn")
	}
}

func BenchmarkDBScan(b *testing.B) {
	db := benchDB(b, func(o *Options) { o.MemTableBytes = 64 << 10 })
	key := make([]byte, 8)
	val := make([]byte, 100)
	for i := 0; i < 10000; i++ {
		binary.BigEndian.PutUint64(key, uint64(i))
		if err := db.Put(key, val); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.BigEndian.PutUint64(key, uint64(i%1000))
		hi := make([]byte, 8)
		binary.BigEndian.PutUint64(hi, uint64(i%1000+100))
		n := 0
		if err := db.Scan(key, hi, func(_, _ []byte) bool {
			n++
			return true
		}); err != nil {
			b.Fatal(err)
		}
		if n != 100 {
			b.Fatalf("scan returned %d, want 100", n)
		}
	}
}
