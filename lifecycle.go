package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

// mu protects the registries, ref counts and transaction admission state.
// Never wait for bbolt, a writer slot or another lock while holding mu.
type pod struct {
	mu       sync.Mutex
	dbs      map[string]*dbRef
	paths    map[string]*dbRef
	txs      map[string]*txRec
	seq      int64
	stopping bool
	rename   func(string, string) error
	reopen   func(string, bool) (*bolt.DB, error)
}

type dbRef struct {
	path     string
	identity os.FileInfo
	refs     int
	db       *bolt.DB
	// Maintenance serializes last-close and replacement. Gate pins db during
	// admission and short views. A queued writer holds neither lock.
	maintenance sync.Mutex
	gate        sync.RWMutex
	writer      chan struct{}
	closed      chan struct{}
}

type txRec struct {
	// Each operation holds use from Begin through the last mmap access.
	use      sync.Mutex
	tx       *bolt.Tx
	dirty    bool
	ref      *dbRef
	handle   string
	writable bool
	cancel   chan struct{}
	started  bool // protected by pod.mu
}

func newPod() *pod {
	return &pod{
		dbs:    make(map[string]*dbRef),
		paths:  make(map[string]*dbRef),
		txs:    make(map[string]*txRec),
		rename: os.Rename,
		reopen: reopenDB,
	}
}

func openDB(path string, noSync bool, existing bool) (*bolt.DB, error) {
	opts := &bolt.Options{Timeout: 2 * time.Second, PageSize: defaultPageSize}
	if existing {
		// Recovery must never silently create a new empty database.
		opts.OpenFile = func(name string, flag int, perm os.FileMode) (*os.File, error) {
			return os.OpenFile(name, flag&^os.O_CREATE, perm)
		}
	}
	db, err := bolt.Open(path, 0600, opts)
	if err == nil {
		db.NoSync = noSync
		db.AllocSize = defaultAllocSize
	}
	return db, err
}

func reopenDB(path string, noSync bool) (*bolt.DB, error) { return openDB(path, noSync, true) }

func resolvedPath(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("missing database path")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if _, err = os.Lstat(abs); os.IsNotExist(err) {
		dir, err := filepath.EvalSymlinks(filepath.Dir(abs))
		if err != nil {
			return "", err
		}
		return filepath.Join(dir, filepath.Base(abs)), nil
	}
	return filepath.EvalSymlinks(abs)
}

func (p *pod) open(args []interface{}) (interface{}, error) {
	path, err := resolvedPath(str(args, 0))
	if err != nil {
		return nil, err
	}
	noSync := len(args) > 1 && args[1] == false
	for {
		p.mu.Lock()
		if p.stopping {
			p.mu.Unlock()
			return nil, fmt.Errorf("pod shutting down")
		}
		ref := p.paths[path]
		if ref == nil {
			ref = &dbRef{path: path, writer: make(chan struct{}, 1), closed: make(chan struct{})}
			ref.maintenance.Lock() // private until published
			p.paths[path] = ref
			p.mu.Unlock()
			ref.db, err = openDB(path, noSync, false)
			if err == nil {
				ref.identity, err = os.Stat(path)
				if err != nil {
					_ = ref.db.Close()
				}
			}
			if err != nil {
				p.mu.Lock()
				delete(p.paths, path)
				p.mu.Unlock()
				ref.maintenance.Unlock()
				return nil, err
			}
		} else {
			p.mu.Unlock()
			ref.maintenance.Lock()
		}
		p.mu.Lock()
		if p.paths[path] != ref {
			p.mu.Unlock()
			ref.maintenance.Unlock()
			continue
		}
		if p.stopping {
			unused := ref.refs == 0
			if unused {
				delete(p.paths, path)
			}
			p.mu.Unlock()
			if unused {
				_ = ref.db.Close()
			}
			ref.maintenance.Unlock()
			return nil, fmt.Errorf("pod shutting down")
		}
		h := p.nextID("db")
		ref.refs++
		p.dbs[h] = ref
		p.mu.Unlock()
		ref.maintenance.Unlock()
		return h, nil
	}
}

func (p *pod) lookup(h string) (*dbRef, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ref := p.dbs[h]
	if ref == nil {
		return nil, fmt.Errorf("no such handle: %s", h)
	}
	return ref, nil
}

func (p *pod) valid(h string, ref *dbRef) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.stopping && p.dbs[h] == ref
}

// Reserve a unique record on the input goroutine, before dispatch. All
// queued calls retain that exact record even if finish removes the ID.
func (p *pod) reserve(id, handle string, writable bool) (*txRec, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopping {
		return nil, fmt.Errorf("pod shutting down")
	}
	if r := p.txs[id]; r != nil {
		return r, nil
	}
	if handle == "" {
		i := strings.LastIndexByte(id, ':')
		if i <= 0 {
			return nil, fmt.Errorf("no such transaction: %s", id)
		}
		handle = id[:i]
		writable = !strings.HasPrefix(id[i+1:], "r")
	}
	ref := p.dbs[handle]
	if ref == nil {
		return nil, fmt.Errorf("no such handle: %s", handle)
	}
	r := &txRec{ref: ref, handle: handle, writable: writable, cancel: make(chan struct{})}
	p.txs[id] = r
	return r, nil
}

func (p *pod) start(id string, r *txRec) error {
	select {
	case <-r.cancel:
		return fmt.Errorf("transaction %s already finished", id)
	default:
	}
	if r.tx != nil {
		return nil
	}
	ref := r.ref
	if r.writable {
		select {
		case ref.writer <- struct{}{}:
		case <-r.cancel:
			return fmt.Errorf("transaction %s cancelled", id)
		}
	}
	ref.gate.RLock()
	defer ref.gate.RUnlock()
	var tx *bolt.Tx
	var err error
	if p.valid(r.handle, ref) {
		tx, err = ref.db.Begin(r.writable)
	}
	p.mu.Lock()
	if tx != nil && p.txs[id] == r && !p.stopping && p.dbs[r.handle] == ref {
		r.tx = tx
		r.started = true
		p.mu.Unlock()
		return nil
	}
	if p.txs[id] == r {
		delete(p.txs, id)
		close(r.cancel)
	}
	p.mu.Unlock()
	if tx != nil {
		_ = tx.Rollback()
	}
	if r.writable {
		<-ref.writer
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("transaction %s cancelled before begin", id)
}

func (p *pod) begin(args []interface{}, writable bool) (interface{}, error) {
	id := p.nextID("tx")
	r, err := p.reserve(id, str(args, 0), writable)
	if err != nil {
		return nil, err
	}
	r.use.Lock()
	defer r.use.Unlock()
	if err = p.start(id, r); err != nil {
		return nil, err
	}
	return id, nil
}

func (r *txRec) end(commit bool) error {
	r.use.Lock()
	defer r.use.Unlock()
	if r.tx == nil {
		return nil
	}
	tx := r.tx
	r.tx = nil
	if r.writable {
		defer func() { <-r.ref.writer }()
	}
	if commit && r.dirty && r.writable {
		return tx.Commit()
	}
	return tx.Rollback()
}

type invocation func() (interface{}, error)

func failure(err error) invocation { return func() (interface{}, error) { return nil, err } }

func (p *pod) prepareFinish(id string, commit bool) invocation {
	p.mu.Lock()
	r := p.txs[id]
	if r != nil {
		delete(p.txs, id)
		close(r.cancel)
	}
	pending := r == nil || !r.started
	p.mu.Unlock()
	return func() (interface{}, error) {
		if r != nil {
			if err := r.end(commit); err != nil {
				return nil, err
			}
		}
		if commit && pending {
			return nil, fmt.Errorf("commit of unknown or pending transaction %q", id)
		}
		return nil, nil
	}
}

func (p *pod) finish(args []interface{}, commit bool) (interface{}, error) {
	return p.prepareFinish(str(args, 0), commit)()
}

// A reader's Rollback can itself wait for another reader during a remap.
// Release snapshots independently so no one reader can strand the others.
func (p *pod) drain(ref *dbRef, handle string, startedOnly bool) {
	var records []*txRec
	p.mu.Lock()
	for id, r := range p.txs {
		if (ref == nil || r.ref == ref) && (handle == "" || r.handle == handle) && (!startedOnly || r.started) {
			delete(p.txs, id)
			close(r.cancel)
			records = append(records, r)
		}
	}
	p.mu.Unlock()
	var wg sync.WaitGroup
	for _, r := range records {
		wg.Go(func() { _ = r.end(false) })
	}
	wg.Wait()
}

func (p *pod) evict(ref *dbRef) {
	p.mu.Lock()
	delete(p.paths, ref.path)
	for h, d := range p.dbs {
		if d == ref {
			delete(p.dbs, h)
		}
	}
	// On reopen failure queued begins may still be waiting on the gate.
	// Cancel them here without waiting for the gate we hold.
	for id, r := range p.txs {
		if r.ref == ref {
			delete(p.txs, id)
			close(r.cancel)
		}
	}
	close(ref.closed)
	p.mu.Unlock()
}

func (p *pod) close(args []interface{}) (interface{}, error) {
	h := str(args, 0)
	ref, err := p.lookup(h)
	if err != nil {
		return nil, err
	}
	ref.maintenance.Lock()
	defer ref.maintenance.Unlock()
	p.mu.Lock()
	if p.dbs[h] != ref {
		p.mu.Unlock()
		return nil, fmt.Errorf("no such handle: %s", h)
	}
	delete(p.dbs, h)
	ref.refs--
	last := ref.refs == 0
	p.mu.Unlock()
	if !last {
		p.drain(ref, h, false)
		return nil, nil
	}
	p.drain(ref, "", false)
	ref.gate.Lock()
	defer ref.gate.Unlock()
	defer p.evict(ref)
	return nil, ref.db.Close()
}

func (p *pod) shutdown() {
	p.mu.Lock()
	p.stopping = true
	var handles []string
	for h := range p.dbs {
		handles = append(handles, h)
	}
	p.mu.Unlock()
	// Release all snapshots together, including across handles sharing a DB.
	p.drain(nil, "", false)
	for _, h := range handles {
		_, _ = p.close([]interface{}{h})
	}
}

func (p *pod) invoke(name string, args []interface{}) (interface{}, error) {
	return p.prepare(name, args)()
}

func (p *pod) prepare(name string, args []interface{}) invocation {
	id := str(args, 0)
	switch name {
	case "begin", "begin-read", "close", "compact":
		if len(args) != 1 || id == "" {
			return failure(fmt.Errorf("%s expects a handle", name))
		}
	case "get-many":
		if len(args) < 3 {
			return failure(fmt.Errorf("get-many expects a list of keys"))
		}
	case "get-paths":
		if len(args) < 4 {
			return failure(fmt.Errorf("get-paths expects a list of keys"))
		}
	}
	switch name {
	case "version":
		return func() (interface{}, error) { return version, nil }
	case "open":
		if id == "" || len(args) > 2 {
			return failure(fmt.Errorf("open expects a path and optional durability flag"))
		}
		if len(args) == 2 && args[1] != nil {
			if _, ok := args[1].(bool); !ok {
				return failure(fmt.Errorf("invalid durability flag"))
			}
		}
		return func() (interface{}, error) { return p.open(args) }
	case "close":
		return func() (interface{}, error) { return p.close(args) }
	case "compact":
		return func() (interface{}, error) { return p.compact(args) }
	case "begin", "begin-read":
		return func() (interface{}, error) { return p.begin(args, name == "begin") }
	case "commit", "rollback":
		if len(args) != 1 || id == "" {
			return failure(fmt.Errorf("%s expects a transaction id", name))
		}
		return p.prepareFinish(id, name == "commit")
	}
	if _, ok := writeArity[name]; ok {
		if err := validateWrite(name, args); err != nil {
			return failure(err)
		}
	} else {
		switch name {
		case "get", "get-many", "get-many-paths", "get-path", "get-paths", "scan", "scan-paths", "buckets", "count", "stats":
			if !strings.Contains(id, ":") {
				if ref, err := p.lookup(id); err == nil {
					return func() (interface{}, error) {
						ref.gate.RLock()
						defer ref.gate.RUnlock()
						if !p.valid(id, ref) {
							return nil, fmt.Errorf("closed handle: %s", id)
						}
						var result interface{}
						err := ref.db.View(func(tx *bolt.Tx) error {
							var err error
							result, err = (&txRec{tx: tx}).execute(name, args)
							return err
						})
						return result, err
					}
				}
			}
		case "raw-size":
		default:
			return failure(fmt.Errorf("unknown var: %s", name))
		}
	}
	r, err := p.reserve(id, "", false)
	if err != nil {
		return failure(err)
	}
	return func() (interface{}, error) {
		r.use.Lock()
		defer r.use.Unlock()
		if err := p.start(id, r); err != nil {
			return nil, err
		}
		return r.execute(name, args)
	}
}
