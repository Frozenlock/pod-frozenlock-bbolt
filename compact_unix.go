//go:build unix

package main

import (
	"fmt"
	"os"
	"syscall"
)

func checkLinks(_ string, info os.FileInfo) error {
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
		return fmt.Errorf("cannot compact a hard-linked database: %s", info.Name())
	}
	return nil
}

func preserveMode(f *os.File, info os.FileInfo) error { return f.Chmod(info.Mode().Perm()) }

func syncDirectory(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
