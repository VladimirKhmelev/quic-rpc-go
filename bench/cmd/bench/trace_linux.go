//go:build linux

package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"

	"golang.org/x/net/bpf"
	"golang.org/x/sys/unix"

	"github.com/VladimirKhmelev/quic-rpc-go/testbed/netns"
)

type traceMeta struct {
	Version    int                     `json:"version"`
	Run        meta                    `json:"run"`
	DropOne    bool                    `json:"drop_one"`
	Armed      int64                   `json:"drop_armed_unix_ns,omitempty"`
	Drops      uint64                  `json:"injected_drops"`
	QUICWindow uint64                  `json:"quic_receive_window_bytes,omitempty"`
	Captures   map[string]captureStats `json:"captures"`
}

type captureStats struct {
	Packets int `json:"packets"`
	Dropped int `json:"dropped_by_kernel"`
}

type captureResult struct {
	stats captureStats
	err   error
}

type capture struct {
	side   netns.End
	stopCh chan struct{}
	done   chan captureResult
}

func startCapture(end netns.End, dir string) (*capture, error) {
	f, err := os.OpenFile(filepath.Join(dir, end.NS+".pcap"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // the requested output directory, with a fixed endpoint name
	if err != nil {
		return nil, err
	}
	fd := -1
	err = netns.Do(end.NS, func() error {
		var err error
		fd, err = captureSocket(end.Dev)
		return err
	})
	if err != nil {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
		return nil, fmt.Errorf("%s capture: %w", end.NS, errors.Join(err, f.Close()))
	}
	c := &capture{side: end, stopCh: make(chan struct{}), done: make(chan captureResult, 1)}
	go func() {
		stats, err := c.record(fd, f)
		c.done <- captureResult{stats: stats, err: errors.Join(err, unix.Close(fd), f.Close())}
	}()
	return c, nil
}

func captureSocket(dev string) (int, error) {
	iface, err := net.InterfaceByName(dev)
	if err != nil {
		return -1, err
	}
	// Protocol zero defers reception until the interface is bound.
	fd, err := unix.Socket(unix.AF_PACKET, unix.SOCK_RAW|unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		return -1, err
	}
	setup := func() error {
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TIMESTAMPNS_NEW, 1); err != nil {
			return err
		}
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUF, 4<<20); err != nil {
			return err
		}
		if err := captureFilter(fd); err != nil {
			return err
		}
		var proto [2]byte
		binary.BigEndian.PutUint16(proto[:], unix.ETH_P_ALL)
		return unix.Bind(fd, &unix.SockaddrLinklayer{Protocol: binary.NativeEndian.Uint16(proto[:]), Ifindex: iface.Index})
	}
	if err := setup(); err != nil {
		return -1, errors.Join(err, unix.Close(fd))
	}
	return fd, nil
}

// The testbed uses untagged Ethernet and IPv4. Accept TCP and UDP on
// either side of the benchmark port, excluding non-initial IP fragments.
func captureFilter(fd int) error {
	program, err := bpf.Assemble([]bpf.Instruction{
		bpf.LoadAbsolute{Off: 12, Size: 2},
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.ETH_P_IP, SkipFalse: 10},
		bpf.LoadAbsolute{Off: 23, Size: 1},
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.IPPROTO_TCP, SkipTrue: 1},
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.IPPROTO_UDP, SkipFalse: 7},
		bpf.LoadAbsolute{Off: 20, Size: 2},
		bpf.JumpIf{Cond: bpf.JumpBitsSet, Val: 0x1fff, SkipTrue: 5},
		bpf.LoadMemShift{Off: 14},
		bpf.LoadIndirect{Off: 14, Size: 2},
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: serverPort, SkipTrue: 3},
		bpf.LoadIndirect{Off: 16, Size: 2},
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: serverPort, SkipTrue: 1},
		bpf.RetConstant{Val: 0},
		bpf.RetConstant{Val: 1 << 18},
	})
	if err != nil {
		return err
	}
	filter := make([]unix.SockFilter, len(program))
	for i, op := range program {
		filter[i] = unix.SockFilter{Code: op.Op, Jt: op.Jt, Jf: op.Jf, K: op.K}
	}
	return unix.SetsockoptSockFprog(fd, unix.SOL_SOCKET, unix.SO_ATTACH_FILTER, &unix.SockFprog{Len: uint16(len(filter)), Filter: &filter[0]}) //nolint:gosec // the fixed program has 14 instructions
}

func (c *capture) record(fd int, f *os.File) (captureStats, error) {
	var stats captureStats
	w := bufio.NewWriterSize(f, 64<<10)
	// Little-endian pcap, nanosecond timestamps, Ethernet link type.
	header := []byte{0x4d, 0x3c, 0xb2, 0xa1, 2, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 1, 0, 0, 0}
	if _, err := w.Write(header); err != nil {
		return stats, err
	}
	packet, control := make([]byte, 1<<18), make([]byte, unix.CmsgSpace(16))
	poll := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}} //nolint:gosec // a Unix descriptor is a C int
	for {
		n, oob, flags, _, err := unix.Recvmsg(fd, packet, control, 0)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EAGAIN):
			select {
			case <-c.stopCh:
				s, err := unix.GetsockoptTpacketStats(fd, unix.SOL_PACKET, unix.PACKET_STATISTICS)
				if err != nil {
					return stats, err
				}
				stats.Dropped = int(s.Drops)
				return stats, w.Flush()
			default:
				if _, err := unix.Poll(poll, 25); err != nil && !errors.Is(err, unix.EINTR) {
					return stats, err
				}
			}
		case err != nil:
			return stats, err
		case flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0:
			return stats, errors.New("truncated packet or timestamp")
		default:
			if err := writePacket(w, packet[:n], control[:oob]); err != nil {
				return stats, err
			}
			stats.Packets++
		}
	}
}

func writePacket(w *bufio.Writer, packet, control []byte) error {
	msgs, err := unix.ParseSocketControlMessage(control)
	if err != nil {
		return err
	}
	for _, m := range msgs {
		if m.Header.Level == unix.SOL_SOCKET && m.Header.Type == unix.SO_TIMESTAMPNS_NEW && len(m.Data) == 16 {
			sec, ns := binary.NativeEndian.Uint64(m.Data[:8]), binary.NativeEndian.Uint64(m.Data[8:])
			if sec > math.MaxUint32 || ns >= 1e9 || uint64(len(packet)) > math.MaxUint32 {
				return errors.New("packet timestamp or length does not fit pcap")
			}
			var h [16]byte
			binary.LittleEndian.PutUint32(h[:4], uint32(sec))
			binary.LittleEndian.PutUint32(h[4:8], uint32(ns))
			size := uint32(len(packet)) //nolint:gosec // checked against the pcap field width above
			binary.LittleEndian.PutUint32(h[8:12], size)
			binary.LittleEndian.PutUint32(h[12:], size)
			if _, err := w.Write(h[:]); err != nil {
				return err
			}
			_, err := w.Write(packet)
			return err
		}
	}
	return errors.New("no packet timestamp from the kernel")
}

func (c *capture) stop() (captureStats, error) {
	close(c.stopCh)
	res := <-c.done
	if res.err == nil && (res.stats.Packets <= 0 || res.stats.Dropped != 0) {
		res.err = fmt.Errorf("invalid %s capture: %d packets, %d dropped by kernel", c.side.NS, res.stats.Packets, res.stats.Dropped)
	}
	return res.stats, res.err
}
