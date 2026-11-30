package lsm

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
)

const crashChildEnv = "LSM_CRASH_CHILD"

// TestCrashHelper is executed as a child process by TestKill9Recovery. It
// writes synced records and then kills itself with SIGKILL, simulating a
// crash without any cleanup or close path.
func TestCrashHelper(t *testing.T) {
	if os.Getenv(crashChildEnv) != "1" {
		t.Skip("helper only runs as crash-test child")
	}
	dir := os.Getenv("LSM_CRASH_DIR")
	n, _ := strconv.Atoi(os.Getenv("LSM_CRASH_N"))
	syncWrites := os.Getenv("LSM_CRASH_SYNC") == "1"

	opts := DefaultOptions(dir)
	opts.Sync = syncWrites
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := db.Put([]byte(fmt.Sprintf("ck%05d", i)), []byte(fmt.Sprintf("val%05d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	select {} // unreachable
}

func runCrashChild(t *testing.T, dir string, n int, syncWrites bool) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelper$", "-test.skip=^$")
	cmd.Env = append(os.Environ(),
		crashChildEnv+"=1",
		"LSM_CRASH_DIR="+dir,
		"LSM_CRASH_N="+strconv.Itoa(n),
		"LSM_CRASH_SYNC="+map[bool]string{true: "1", false: "0"}[syncWrites],
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signal() == syscall.SIGKILL {
				return // expected death by SIGKILL
			}
		}
		t.Fatalf("crash child failed unexpectedly: %v\n%s", err, out)
	}
}

// TestKill9SyncedZeroLoss verifies the durability contract: every record
// acknowledged with per-write fsync survives kill -9 with zero data loss.
func TestKill9SyncedZeroLoss(t *testing.T) {
	if testing.Short() {
		t.Skip("crash test skipped in -short mode")
	}
	dir := t.TempDir()
	const n = 300
	runCrashChild(t, dir, n, true)

	db, err := Open(DefaultOptions(dir))
	if err != nil {
		t.Fatalf("reopen after kill -9: %v", err)
	}
	defer db.Close()
	for i := 0; i < n; i++ {
		v, ok, err := db.Get([]byte(fmt.Sprintf("ck%05d", i)))
		if err != nil || !ok || !bytes.Equal(v, []byte(fmt.Sprintf("val%05d", i))) {
			t.Fatalf("record %d lost after kill -9: ok=%v v=%q err=%v", i, ok, v, err)
		}
	}
	t.Logf("all %d synced records recovered after SIGKILL", n)
}

// TestKill9UnsyncedPrefix verifies that even without per-write fsync the
// database reopens cleanly and contains a valid, consistent prefix of the
// acknowledged writes (torn tail discarded, no corruption).
func TestKill9UnsyncedPrefix(t *testing.T) {
	if testing.Short() {
		t.Skip("crash test skipped in -short mode")
	}
	dir := t.TempDir()
	const n = 300
	runCrashChild(t, dir, n, false)

	db, err := Open(DefaultOptions(dir))
	if err != nil {
		t.Fatalf("reopen after kill -9: %v", err)
	}
	defer db.Close()
	present := 0
	for i := 0; i < n; i++ {
		v, ok, err := db.Get([]byte(fmt.Sprintf("ck%05d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if !bytes.Equal(v, []byte(fmt.Sprintf("val%05d", i))) {
			t.Fatalf("record %d corrupted after unsynced kill -9: %q", i, v)
		}
		present++
	}
	if present == 0 {
		t.Fatal("no prefix of unsynced writes survived; WAL broken")
	}
	t.Logf("%d/%d unsynced records formed a clean prefix after SIGKILL", present, n)
}
