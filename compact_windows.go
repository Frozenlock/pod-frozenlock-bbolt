package main

import (
	"fmt"
	"os"
	"syscall"
)

func checkLinks(path string, _ os.FileInfo) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	var data syscall.ByHandleFileInformation
	if err = syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &data); err != nil {
		return err
	}
	if data.NumberOfLinks > 1 {
		return fmt.Errorf("cannot compact a hard-linked database: %s", path)
	}
	return nil
}

// The Windows file mapping is closed before replacement. Go does not offer
// directory fsync or POSIX permissions on this platform.
func preserveMode(f *os.File, info os.FileInfo) error { return nil }
func syncDirectory(dir string) error                  { return nil }
