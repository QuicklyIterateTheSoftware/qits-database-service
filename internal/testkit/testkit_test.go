package testkit

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { Main(m) }

// pgtest removes its binaries before Main stops the server, so the stop must
// not need them.
func TestStopWithoutTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, pgtest.AdminDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	var bin string
	err = conn.QueryRow(ctx, "SELECT setting FROM pg_config WHERE name = 'BINDIR'").Scan(&bin)
	conn.Close(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// A copy to remove: pgtest's binaries are shared with other processes. The
	// whole tree, as Postgres finds its share and lib folders from bin.
	binaries := filepath.Join(t.TempDir(), "binaries")
	if out, err := exec.CommandContext(ctx, "cp", "-RL", filepath.Dir(bin), binaries).CombinedOutput(); err != nil {
		t.Fatalf("copy the binaries: %v: %s", err, out)
	}
	// Under serverDir, not t.TempDir, which would remove the data of a server
	// that did not stop.
	dir, err := os.MkdirTemp(serverDir, "stop-")
	if err != nil {
		t.Fatal(err)
	}
	stopOwn := func() error { return nil }
	t.Cleanup(func() {
		if err := stopOwn(); err != nil {
			t.Error(err)
		}
	})
	if _, err := startFrom(ctx, filepath.Join(binaries, filepath.Base(bin)), dir, &stopOwn); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "data", "postmaster.pid"))
	if err != nil {
		t.Fatal(err)
	}
	first, _, _ := strings.Cut(string(raw), "\n")
	pid, err := strconv.Atoi(first)
	if err != nil || !running(pid) {
		t.Fatalf("no running server, pid %q", first)
	}

	if err := os.RemoveAll(binaries); err != nil {
		t.Fatal(err)
	}
	if err := stopOwn(); err != nil {
		t.Fatal(err)
	}
	if running(pid) {
		t.Errorf("Postgres, pid %d, still runs", pid)
	}
}

// shell starts a shell that does trap on SIGQUIT, and answers a data directory
// whose postmaster.pid names it. It is reaped only when the test ends.
func shell(t *testing.T, trap string) (data string, pid int) {
	t.Helper()
	cmd := exec.Command("sh", "-c", `trap "`+trap+`" QUIT; echo ready; while :; do sleep 0.1; done`)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
	})
	if _, err := bufio.NewReader(out).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	return pidFile(t, strconv.Itoa(cmd.Process.Pid)+"\n"), cmd.Process.Pid
}

// pidFile is a data directory with a postmaster.pid of content.
func pidFile(t *testing.T, content string) string {
	t.Helper()
	data := t.TempDir()
	if err := os.WriteFile(filepath.Join(data, "postmaster.pid"), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return data
}

func TestStopAServerThatStays(t *testing.T) {
	data, pid := shell(t, "")
	err := stopServer(data, 200*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), strconv.Itoa(pid)) || !strings.Contains(err.Error(), data) {
		t.Errorf("want an error naming pid %d and %s, got %v", pid, data, err)
	}
}

func TestStopAZombie(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("a zombie is told apart through /proc")
	}
	data, _ := shell(t, "exit 0")
	if err := stopServer(data, 10*time.Second); err != nil {
		t.Error(err)
	}
}

func TestStopWithoutAServer(t *testing.T) {
	if err := stopServer(t.TempDir(), time.Second); err != nil {
		t.Errorf("no postmaster.pid: %v", err)
	}
	for _, content := range []string{"1\n", "0\n", "-1\n", "garbage\n", ""} {
		if err := stopServer(pidFile(t, content), time.Second); err == nil {
			t.Errorf("postmaster.pid %q: no error", content)
		}
	}
}

func TestFinish(t *testing.T) {
	failed := func() error { return errors.New("the server stays (expected by the test)") }
	stopped := func() error { return nil }
	for _, c := range []struct {
		code, want int
		stop       func() error
		kept       bool
	}{
		{0, 1, failed, true},
		{2, 2, failed, true},
		{0, 0, stopped, false},
		{2, 2, stopped, false},
	} {
		dir := t.TempDir()
		if got := finish(c.code, c.stop, dir); got != c.want {
			t.Errorf("code %d, directory kept %t: got %d, want %d", c.code, c.kept, got, c.want)
		}
		if _, err := os.Stat(dir); (err == nil) != c.kept {
			t.Errorf("code %d: directory kept %t, want %t", c.code, err == nil, c.kept)
		}
	}
}
