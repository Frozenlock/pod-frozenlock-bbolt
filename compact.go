package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

func (p *pod) compact(args []interface{}) (interface{}, error) {
	h := str(args, 0)
	ref, err := p.lookup(h)
	if err != nil {
		return nil, err
	}
	// Wait outside maintenance so a close can still cancel a blocked writer.
	select {
	case ref.writer <- struct{}{}:
	case <-ref.closed:
		return nil, fmt.Errorf("closed handle: %s", h)
	}
	defer func() { <-ref.writer }()
	ref.maintenance.Lock()
	defer ref.maintenance.Unlock()
	if !p.valid(h, ref) {
		return nil, fmt.Errorf("closed handle: %s", h)
	}
	path := ref.path
	dir := filepath.Dir(path)
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !os.SameFile(info, ref.identity) {
		return nil, fmt.Errorf("database file was replaced: %s", path)
	}
	if err = checkLinks(path, info); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, ".bbolt-compact-*")
	if err != nil {
		return nil, err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	// Hand bbolt the exclusively created descriptor without reopening by name.
	dst, err := bolt.Open(tmp, 0600, &bolt.Options{Timeout: 2 * time.Second, PageSize: defaultPageSize,
		OpenFile: func(string, int, os.FileMode) (*os.File, error) { return f, nil },
	})
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	defer dst.Close()
	dst.AllocSize = compactAllocSize
	dst.NoSync = true
	if err = bolt.Compact(dst, ref.db, compactTxMaxSize); err != nil {
		return nil, err
	}
	if err = preserveMode(f, info); err != nil {
		return nil, err
	}
	if err = dst.Sync(); err != nil {
		return nil, err
	}
	if err = dst.Close(); err != nil {
		return nil, err
	}
	current, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !os.SameFile(info, current) {
		return nil, fmt.Errorf("database changed during compact: %s", path)
	}

	// Permit reads during the copy. Only the swap excludes new snapshots.
	ref.gate.Lock()
	defer ref.gate.Unlock()
	p.drain(ref, "", true)
	noSync := ref.db.NoSync
	err = ref.db.Close()
	if err == nil {
		err = p.rename(tmp, path)
		if err == nil {
			err = syncDirectory(dir)
		}
	}
	// Whichever file survived, never leave a closed DB in the registry.
	db, reopenErr := p.reopen(path, noSync)
	if reopenErr == nil {
		ref.identity, reopenErr = os.Stat(path)
		if reopenErr != nil {
			_ = db.Close()
		}
	}
	if reopenErr != nil {
		p.evict(ref)
		return nil, errors.Join(err, fmt.Errorf("reopening %s after compact (handles invalidated): %w", path, reopenErr))
	}
	ref.db = db
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{"before": info.Size(), "after": fileSize(path)}, nil
}
