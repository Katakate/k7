// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
// Package sparse copies files without filling holes.
package sparse

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// Copy writes src to dst, keeping holes. It tries a reflink first, then
// copy_file_range over SEEK_DATA extents.
func Copy(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	info, err := in.Stat()
	if err != nil {
		_ = in.Close()
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode.Perm())
	if err != nil {
		_ = in.Close()
		return err
	}
	copyErr := cloneOrCopy(in, out, info.Size())
	inErr := in.Close()
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	if inErr != nil {
		return inErr
	}
	return closeErr
}

func cloneOrCopy(in, out *os.File, size int64) error {
	if err := unix.IoctlFileClone(int(out.Fd()), int(in.Fd())); err == nil {
		return nil
	}
	if err := out.Truncate(size); err != nil {
		return err
	}
	return copyExtents(int(in.Fd()), int(out.Fd()), size)
}

func copyExtents(in, out int, size int64) error {
	off := int64(0)
	for off < size {
		data, err := unix.Seek(in, off, unix.SEEK_DATA)
		if err == unix.ENXIO {
			return nil
		}
		if err != nil {
			return copyRange(in, out, off, size-off)
		}
		hole, err := unix.Seek(in, data, unix.SEEK_HOLE)
		if err != nil {
			hole = size
		}
		if hole > size {
			hole = size
		}
		if err := copyRange(in, out, data, hole-data); err != nil {
			return err
		}
		off = hole
	}
	return nil
}

func copyRange(in, out int, off, n int64) error {
	for n > 0 {
		chunk := n
		if chunk > 1<<30 {
			chunk = 1 << 30
		}
		inOff, outOff := off, off
		copied, err := unix.CopyFileRange(in, &inOff, out, &outOff, int(chunk), 0)
		if err != nil {
			return err
		}
		if copied == 0 {
			return fmt.Errorf("copy_file_range wrote 0 bytes at %d", off)
		}
		off += int64(copied)
		n -= int64(copied)
	}
	return nil
}
