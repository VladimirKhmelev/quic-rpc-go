//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/VladimirKhmelev/quic-rpc-go/testbed/netns"
)

func TestTraceRun(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "trace")
	cmd := command(t, "trace", "-transport", "quic", "-load", "small", "-warmup", "0s", "-duration", "200ms",
		"-client-cpus", "", "-server-cpus", "", "-out", dir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if strings.Contains(stderr.String(), netns.ErrUnavailable.Error()) && os.Getenv("QRPC_TESTBED_REQUIRED") == "" {
			t.Skip(netns.ErrUnavailable)
		}
		t.Fatalf("trace: %v\n%s", err, &stderr)
	}
	data, err := os.ReadFile(filepath.Join(dir, "trace.json")) //nolint:gosec // the test's own file
	if err != nil {
		t.Fatal(err)
	}
	var m traceMeta
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if m.Version != 1 || m.DropOne || m.Drops != 0 || len(readCalls(t, dir)) == 0 {
		t.Fatalf("unexpected trace manifest %+v", m)
	}
	for _, side := range []string{netns.Client, netns.Server} {
		s, ok := m.Captures[side]
		if !ok || s.Packets < 3 || s.Dropped != 0 {
			t.Fatalf("capture %s: %+v", side, s)
		}
		path := filepath.Join(dir, side+".pcap")
		pcap, err := os.ReadFile(path) //nolint:gosec // the test's own file
		if err != nil || !bytes.HasPrefix(pcap, []byte{0x4d, 0x3c, 0xb2, 0xa1}) {
			t.Fatalf("pcap %s: %d bytes, %v", side, len(pcap), err)
		}
		qlog, err := filepath.Glob(filepath.Join(dir, side+"-*.sqlog"))
		if err != nil || len(qlog) != 1 {
			t.Fatalf("qlog %s: %v, %v", side, qlog, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "meta.json")); !os.IsNotExist(err) {
		t.Fatalf("diagnostic run published series metadata: %v", err)
	}
	if keys, err := os.Stat(filepath.Join(dir, "tls.keys")); err != nil || keys.Mode().Perm() != 0o600 || keys.Size() == 0 {
		t.Fatalf("TLS key log: %v, %v", keys, err)
	}
}

func TestTraceInterrupted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "trace")
	cmd := command(t, "trace", "-transport", "quic", "-load", "small", "-warmup", "0s", "-duration", "30s",
		"-client-cpus", "", "-server-cpus", "", "-out", dir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill() }()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	path := filepath.Join(dir, "client-rpc.jsonl")
waitForCalls:
	for {
		select {
		case err := <-done:
			if strings.Contains(stderr.String(), netns.ErrUnavailable.Error()) && os.Getenv("QRPC_TESTBED_REQUIRED") == "" {
				t.Skip(netns.ErrUnavailable)
			}
			t.Fatalf("trace exited before cancellation: %v\n%s", err, &stderr)
		case <-deadline.C:
			t.Fatal("trace did not start making calls")
		case <-tick.C:
			if info, err := os.Stat(path); err == nil && info.Size() > 0 {
				break waitForCalls
			}
		}
	}
	// The terminal delivers Ctrl-C to every process in its group. For a
	// signal directed at just the outer process, netns relays SIGTERM.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(stderr.String(), "interrupted") {
			t.Fatalf("canceled trace: %v\n%s", err, &stderr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("trace did not exit after cancellation")
	}
	if _, err := os.Stat(filepath.Join(dir, "trace.json")); !os.IsNotExist(err) {
		t.Fatalf("canceled trace published a success manifest: %v", err)
	}
	for _, side := range []string{netns.Client, netns.Server} {
		info, err := os.Stat(filepath.Join(dir, side+".pcap"))
		if err != nil || info.Size() <= 24 {
			t.Fatalf("canceled trace did not flush %s capture: %v, %v", side, info, err)
		}
	}
}
