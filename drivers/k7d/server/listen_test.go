// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package server

import (
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

const nodeAgentUID = 65532

func TestListenSocketModeLetsTheNodeAgentUIDConnect(t *testing.T) {
	if path := os.Getenv("K7_TEST_DIAL_SOCKET"); path != "" {
		if err := dialUnix(path); err != nil {
			t.Fatal(err)
		}
		return
	}
	if runAsRoot(t) {
		return
	}

	dir, err := os.MkdirTemp("/tmp", "k7-driver-sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "k7d.sock")
	lis, err := listen(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go acceptClose(lis)

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatal("socket stat is missing uid and gid")
	}
	perm := info.Mode().Perm()
	if int(st.Uid) != 0 || int(st.Gid) != nodeAgentGID {
		t.Fatalf("socket owner %d:%d, want 0:%d", st.Uid, st.Gid, nodeAgentGID)
	}
	if perm != driverSocketMode {
		t.Fatalf("socket mode %04o, want %04o", perm, driverSocketMode)
	}
	if perm&0o007 != 0 {
		t.Fatalf("socket mode %04o is world-accessible", perm)
	}
	if unixConnectAllowed(driverSocketMode, 0, 0, nodeAgentUID, nodeAgentGID) {
		t.Fatal("root:root 0660 lets uid 65532 connect")
	}
	if !unixConnectAllowed(perm, int(st.Uid), int(st.Gid), nodeAgentUID, nodeAgentGID) {
		t.Fatalf("mode %04o group %d does not let uid 65532 connect", perm, st.Gid)
	}

	if err := dialAs(path, nodeAgentUID, nodeAgentGID); err != nil {
		t.Fatalf("uid 65532 cannot dial the driver socket: %v", err)
	}

	rootPath := filepath.Join(dir, "root.sock")
	rootLis, err := net.Listen("unix", rootPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rootLis.Close() })
	go acceptClose(rootLis)
	if err := os.Chown(rootPath, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(rootPath, 0o660); err != nil {
		t.Fatal(err)
	}
	if err := dialAs(rootPath, nodeAgentUID, nodeAgentGID); err == nil {
		t.Fatal("uid 65532 dialed a root:root 0660 socket")
	}
}

func TestListenFailsWhenChownFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "k7d.sock")
	_, err := listenSocket(path, func(string, int, int) error {
		return errors.New("chown denied")
	}, os.Chmod)
	if err == nil || !strings.Contains(err.Error(), "chown driver socket") {
		t.Fatalf("chown failure: %v", err)
	}
	if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("socket left after chown failure: %v", statErr)
	}
}

func TestListenFailsWhenChmodFails(t *testing.T) {
	if runAsRoot(t) {
		return
	}
	path := filepath.Join(t.TempDir(), "k7d.sock")
	_, err := listenSocket(path, os.Chown, func(string, os.FileMode) error {
		return errors.New("chmod denied")
	})
	if err == nil || !strings.Contains(err.Error(), "chmod driver socket") {
		t.Fatalf("chmod failure: %v", err)
	}
	if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("socket left after chmod failure: %v", statErr)
	}
}

func acceptClose(lis net.Listener) {
	for {
		conn, err := lis.Accept()
		if err != nil {
			return
		}
		_ = conn.Close()
	}
}

func unixConnectAllowed(perm os.FileMode, sockUID, sockGID, uid, gid int) bool {
	if uid == sockUID {
		return perm&0o200 != 0
	}
	if gid == sockGID {
		return perm&0o020 != 0
	}
	return perm&0o002 != 0
}

func dialUnix(path string) error {
	conn, err := net.Dial("unix", path)
	if err != nil {
		return err
	}
	return conn.Close()
}

func dialAs(path string, uid, gid int) error {
	cmd := exec.Command("setpriv", "--reuid="+strconv.Itoa(uid), "--regid="+strconv.Itoa(gid), "--clear-groups",
		os.Args[0], "-test.run=^TestListenSocketModeLetsTheNodeAgentUIDConnect$")
	cmd.Env = append(os.Environ(), "K7_TEST_DIAL_SOCKET="+path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return errors.New(strings.TrimSpace(string(out) + " " + err.Error()))
	}
	return nil
}

func runAsRoot(t *testing.T) bool {
	t.Helper()
	if os.Geteuid() == 0 {
		return false
	}
	cmd := exec.Command("sudo", "-n", "-E", os.Args[0], "-test.run=^"+t.Name()+"$", "-test.count=1")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	return true
}
