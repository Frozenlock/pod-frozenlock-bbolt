package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zeebo/bencode"
	bolt "go.etcd.io/bbolt"
)

func mustCall(t *testing.T, p *pod, name string, args ...interface{}) interface{} {
	t.Helper()
	v, err := p.invoke(name, args)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return v
}

func testStore(t *testing.T) (*pod, string, string) {
	t.Helper()
	p := newPod()
	path := filepath.Join(t.TempDir(), "test.db")
	h := mustCall(t, p, "open", path, false).(string)
	t.Cleanup(p.shutdown)
	return p, h, path
}

func asyncCall(call invocation) <-chan error {
	ch := make(chan error, 1)
	go func() { _, err := call(); ch <- err }()
	return ch
}

func await(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("operation deadlocked")
		return nil
	}
}

func TestPendingDispatch(t *testing.T) {
	p, h, _ := testStore(t)
	for _, finish := range []string{"rollback", "commit"} {
		id := h + ":42"
		request := decodeCall(map[string]interface{}{"var": ns + "/put", "args": fmt.Sprintf(`["%s","b","key","late"]`, id)}, p)
		_, err := p.invoke(finish, []interface{}{id})
		if (err != nil) != (finish == "commit") {
			t.Fatalf("%s: %v", finish, err)
		}
		if _, err = request(); err == nil {
			t.Fatal("cancelled request ran")
		}
	}
	tx := mustCall(t, p, "begin", h)
	mustCall(t, p, "rollback", tx)
}

func TestConcurrentLazyCalls(t *testing.T) {
	p, h, _ := testStore(t)
	id := h + ":123"
	calls := make([]invocation, 64)
	for i := range calls {
		calls[i] = p.prepare("put", []interface{}{id, "b", fmt.Sprint(i), "v"})
	}
	done := make([]<-chan error, len(calls))
	for i, call := range calls {
		done[i] = asyncCall(call)
	}
	for _, ch := range done {
		if err := await(t, ch); err != nil {
			t.Fatal(err)
		}
	}
	mustCall(t, p, "commit", id)
	if got := mustCall(t, p, "count", h, "b"); got != uint64(len(calls)) {
		t.Fatalf("count: %v", got)
	}
}

func TestCloseAndShutdownCancelQueuedWriter(t *testing.T) {
	for _, action := range []string{"close", "shutdown"} {
		t.Run(action, func(t *testing.T) {
			p, h, _ := testStore(t)
			mustCall(t, p, "begin", h)
			waiting := asyncCall(p.prepare("put", []interface{}{h + ":1", "b", "k", "v"}))
			done := asyncCall(func() (interface{}, error) {
				if action == "close" {
					return p.close([]interface{}{h})
				}
				p.shutdown()
				return nil, nil
			})
			if err := await(t, done); err != nil {
				t.Fatal(err)
			}
			if err := await(t, waiting); err == nil {
				t.Fatal("writer admitted during close")
			}
		})
	}
}

func TestScanDrainsBeforeInvalidation(t *testing.T) {
	for _, action := range []string{"compact", "rollback", "close", "shutdown", "commit"} {
		t.Run(action, func(t *testing.T) {
			p, h, _ := testStore(t)
			mustCall(t, p, "put", h+":1", "b", "k", "v")
			mustCall(t, p, "commit", h+":1")
			id := h + ":r2"
			mustCall(t, p, "count", id, "b")
			r := p.txs[id]
			// Hold the real operation lock until cancellation reaches this snapshot,
			// then exercise the cursor while the closer is waiting for it.
			r.use.Lock()
			done := asyncCall(func() (interface{}, error) {
				switch action {
				case "shutdown":
					p.shutdown()
					return nil, nil
				case "close", "compact":
					return p.invoke(action, []interface{}{h})
				default:
					return p.invoke(action, []interface{}{id})
				}
			})
			select {
			case <-r.cancel:
			case <-time.After(5 * time.Second):
				r.use.Unlock()
				t.Fatal("no cancellation")
			}
			got, err := r.scan([]interface{}{id, "b"})
			r.use.Unlock()
			if err != nil || string(got.(rawJSON)) != `[["k",["doc","v"]]]` {
				t.Fatalf("scan: %s %v", got, err)
			}
			if err = await(t, done); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCompactRecoveryAndIsolation(t *testing.T) {
	for _, fail := range []string{"rename", "reopen"} {
		t.Run(fail, func(t *testing.T) {
			p, h, path := testStore(t)
			h2 := mustCall(t, p, "open", path, false)
			other := mustCall(t, p, "open", path+".other")
			mustCall(t, p, "put", h+":1", "b", "k", "kept")
			mustCall(t, p, "commit", h+":1")
			injected := errors.New("injected failure")
			entered, resume := make(chan struct{}), make(chan struct{})
			p.rename = func(a, b string) error {
				close(entered)
				<-resume
				if fail == "rename" {
					return injected
				}
				return os.Rename(a, b)
			}
			if fail == "reopen" {
				p.reopen = func(string, bool) (*bolt.DB, error) { return nil, injected }
			}
			done := asyncCall(p.prepare("compact", []interface{}{h}))
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				close(resume)
				t.Fatal("no rename")
			}
			unrelated := asyncCall(func() (interface{}, error) {
				id, err := p.begin([]interface{}{other}, true)
				if err != nil {
					return nil, err
				}
				return p.finish([]interface{}{id}, false)
			})
			err := await(t, unrelated)
			close(resume)
			if err != nil {
				t.Fatal(err)
			}
			if err = await(t, done); !errors.Is(err, injected) {
				t.Fatalf("expected injected error: %v", err)
			}
			for _, handle := range []interface{}{h, h2} {
				_, err = p.invoke("stats", []interface{}{handle})
				if (err != nil) != (fail == "reopen") {
					t.Fatalf("stale handle %v: %v", handle, err)
				}
			}
			reopened := mustCall(t, p, "open", path, false)
			if got := mustCall(t, p, "get", reopened, "b", "k"); string(got.(rawJSON)) != `["doc","kept"]` {
				t.Fatal(got)
			}
			if temps, _ := filepath.Glob(filepath.Join(filepath.Dir(path), ".bbolt-compact-*")); len(temps) > 0 {
				t.Fatal(temps)
			}
		})
	}
}

func TestCompactMultiCommit(t *testing.T) {
	p, h, path := testStore(t)
	sentinel := path + ".compact"
	if err := os.WriteFile(sentinel, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		alias := path + ".alias"
		if err := os.Symlink(path, alias); err != nil {
			t.Fatal(err)
		}
		h = mustCall(t, p, "open", alias, false).(string)
	}
	ref, _ := p.lookup(h)
	// Direct stored values avoid compression. Reuse a single immutable buffer.
	block := bytes.Repeat([]byte("x"), 1<<20)
	for batch := 0; batch < 9; batch++ {
		err := ref.db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("b"))
			if err != nil {
				return err
			}
			for i := 0; i < 8; i++ {
				if err := putKey(b, []byte(fmt.Sprintf("%02d", 8*batch+i)), block); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	mustCall(t, p, "compact", h)
	if runtime.GOOS != "windows" {
		if _, err := os.Readlink(path + ".alias"); err != nil {
			t.Fatal(err)
		}
	}
	if data, err := os.ReadFile(sentinel); err != nil || string(data) != "keep" {
		t.Fatalf("sentinel: %s %v", data, err)
	}
	if err := ref.db.View(func(tx *bolt.Tx) error {
		if tx.ID() < 3 {
			return fmt.Errorf("only one compact commit: txid %d", tx.ID())
		}
		b := tx.Bucket([]byte("b"))
		if b.Sequence() != 72 {
			return fmt.Errorf("sequence %d", b.Sequence())
		}
		for i := 0; i < 72; i++ {
			if !bytes.Equal(b.Get([]byte(fmt.Sprintf("%02d", i))), block) {
				return fmt.Errorf("record %d", i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStatsDuringGrowthAndCompact(t *testing.T) {
	p, h, _ := testStore(t)
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; i < 250; i++ {
			if _, err := p.invoke("stats", []interface{}{h}); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for i := 0; i < 15; i++ {
		id := fmt.Sprintf("%s:%d", h, i)
		mustCall(t, p, "put", id, "b", fmt.Sprint(i), strings.Repeat("data", 500))
		mustCall(t, p, "commit", id)
		if i%5 == 0 {
			mustCall(t, p, "compact", h)
		}
	}
	wg.Wait()
}

type brokenOutput struct{}

func (brokenOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestProtocolErrorsAndShutdown(t *testing.T) {
	var wire, out bytes.Buffer
	enc := bencode.NewEncoder(&wire)
	for i, v := range []string{ns + "/version", strings.Repeat("x", len(ns)) + "/version"} {
		if err := enc.Encode(map[string]string{"op": "invoke", "id": fmt.Sprint(i), "var": v, "args": "[]"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Encode(map[string]string{"op": "shutdown"}); err != nil {
		t.Fatal(err)
	}
	if err := serve(io.NopCloser(&wire), &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "unknown var") || !strings.Contains(out.String(), version) {
		t.Fatal(out.String())
	}
	if err := serve(io.NopCloser(strings.NewReader("x")), io.Discard); err == nil {
		t.Fatal("bad frame accepted")
	}
	if err := serve(io.NopCloser(strings.NewReader("d2:op8:describee")), brokenOutput{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}

func TestSharedHandleCloseAndHardLinks(t *testing.T) {
	p, h, path := testStore(t)
	other := mustCall(t, p, "open", path, false).(string)
	mustCall(t, p, "put", h+":1", "b", "k", "uncommitted")
	mustCall(t, p, "close", h)
	if err := await(t, asyncCall(p.prepare("put", []interface{}{other + ":2", "b", "k", "ok"}))); err != nil {
		t.Fatal(err)
	}
	mustCall(t, p, "commit", other+":2")
	if err := os.Link(path, path+".link"); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	if _, err := p.invoke("compact", []interface{}{other}); err == nil {
		t.Fatal("compact split a hard-linked file")
	}
	if got := mustCall(t, p, "get", other, "b", "k"); string(got.(rawJSON)) != `["doc","ok"]` {
		t.Fatal(got)
	}
}

func TestProtocolTruncatedFrame(t *testing.T) {
	if err := serve(io.NopCloser(strings.NewReader("d2:op")), io.Discard); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if err := serve(io.NopCloser(strings.NewReader("")), io.Discard); err != nil {
		t.Fatal(err)
	}
}
