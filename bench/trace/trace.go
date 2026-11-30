// Package trace records diagnostic events for the isolated benchmark.
package trace

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"
	grpcmd "google.golang.org/grpc/metadata"

	rpcmd "github.com/VladimirKhmelev/quic-rpc-go/rpc/metadata"
	"github.com/VladimirKhmelev/quic-rpc-go/rpc/transport"
	rpcquic "github.com/VladimirKhmelev/quic-rpc-go/rpc/transport/quic"
)

// CallHeader associates an HTTP/2 or QUIC request with the scheduled call.
const CallHeader = "x-qrpc-trace-id"

type callKey struct{}

type event struct {
	At         int64  `json:"unix_ns"`
	Name       string `json:"event"`
	Seq        int    `json:"seq"`
	Kind       string `json:"kind,omitempty"`
	Code       uint32 `json:"code,omitempty"`
	Connection string `json:"connection,omitempty"`
	Stream     int64  `json:"stream"`
}

// Recorder writes one child process's events and owns its trace files.
type Recorder struct {
	dir, side string
	window    uint64
	mu        sync.Mutex
	err       error
	events    *os.File
	keys      *os.File
	qlogs     sync.WaitGroup
}

// Open starts the event log of one endpoint in the diagnostic directory.
func Open(dir, side string, window uint64) (*Recorder, error) {
	r := &Recorder{dir: dir, side: side, window: window}
	f, err := create(filepath.Join(dir, side+"-rpc.jsonl"))
	if err != nil {
		return nil, err
	}
	r.events = f
	return r, nil
}

func create(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // the requested diagnostic output, created exclusively
}

// Close waits for qlog writes and closes the files after the endpoint stops.
func (r *Recorder) Close() error {
	r.qlogs.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.keys != nil {
		r.err = errors.Join(r.err, r.keys.Close())
	}
	return errors.Join(r.err, r.events.Close())
}

// TLS records session secrets only for the synthetic client connection.
func (r *Recorder) TLS(conf *tls.Config) (*tls.Config, error) {
	f, err := create(filepath.Join(r.dir, "tls.keys"))
	if err != nil {
		return nil, err
	}
	r.keys = f
	c := conf.Clone()
	c.KeyLogWriter = f
	return c, nil
}

func (r *Recorder) record(e event) {
	e.At = time.Now().UnixNano()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err == nil {
		r.err = json.NewEncoder(r.events).Encode(e)
	}
}

// Begin marks a unary RPC and returns its context and completion callback.
func (r *Recorder) Begin(ctx context.Context, seq int, kind string) (context.Context, func(uint32)) {
	r.record(event{Name: "rpc_start", Seq: seq, Kind: kind})
	id := strconv.Itoa(seq)
	ctx = context.WithValue(ctx, callKey{}, seq)
	ctx = rpcmd.AppendToOutgoingContext(ctx, CallHeader, id)
	ctx = grpcmd.AppendToOutgoingContext(ctx, CallHeader, id)
	return ctx, func(code uint32) { r.record(event{Name: "rpc_end", Seq: seq, Kind: kind, Code: code}) }
}

// ServerCall marks when an identified request reaches the handler and when
// the handler returns its response to the transport.
func (r *Recorder) ServerCall(ids []string) func() {
	if len(ids) != 1 {
		return func() {}
	}
	seq, err := strconv.Atoi(ids[0])
	if err != nil {
		return func() {}
	}
	r.record(event{Name: "handler_start", Seq: seq})
	return func() { r.record(event{Name: "handler_end", Seq: seq}) }
}

// QUICConfig enables connection tracing at the server.
func (r *Recorder) QUICConfig() *quic.Config {
	return r.quicConfig(func(quic.ConnectionID) {})
}

func (r *Recorder) quicConfig(id func(quic.ConnectionID)) *quic.Config {
	return &quic.Config{
		InitialStreamReceiveWindow:     r.window,
		MaxStreamReceiveWindow:         r.window,
		InitialConnectionReceiveWindow: r.window,
		MaxConnectionReceiveWindow:     r.window,
		Tracer: func(_ context.Context, client bool, connID quic.ConnectionID) qlogwriter.Trace {
			id(connID)
			f, err := create(filepath.Join(r.dir, fmt.Sprintf("%s-%s.sqlog", r.side, connID)))
			if err != nil {
				r.fail(err)
				return nil
			}
			tr := qlogwriter.NewConnectionFileSeq(qlogFile{f, r}, client, connID, []string{qlog.EventSchema})
			r.qlogs.Go(tr.Run)
			return tr
		},
	}
}

func (r *Recorder) fail(err error) {
	if err != nil {
		r.mu.Lock()
		r.err = errors.Join(r.err, err)
		r.mu.Unlock()
	}
}

type qlogFile struct {
	*os.File
	recorder *Recorder
}

func (f qlogFile) Write(b []byte) (int, error) {
	n, err := f.File.Write(b)
	f.recorder.fail(err)
	return n, err
}

func (f qlogFile) Close() error {
	err := f.File.Close()
	f.recorder.fail(err)
	return err
}

// QUICDialer associates the stream allocated by quic-go with the unary
// call ID. The diagnostic client uses regular, handshake-complete dials.
func (r *Recorder) QUICDialer(addr string, tlsConf *tls.Config) transport.Dialer {
	return dialer{recorder: r, addr: addr, tls: tlsConf}
}

type dialer struct {
	recorder *Recorder
	addr     string
	tls      *tls.Config
}

func (d dialer) Dial(ctx context.Context) (transport.Conn, error) {
	var id quic.ConnectionID
	config := d.recorder.quicConfig(func(cid quic.ConnectionID) { id = cid })
	dial := &rpcquic.Dialer{Addr: d.addr, TLSConfig: d.tls, QUICConfig: config}
	c, err := dial.Dial(ctx)
	if err != nil {
		return nil, err
	}
	return tracedConn{Conn: c, recorder: d.recorder, id: id.String()}, nil
}

type tracedConn struct {
	transport.Conn
	recorder *Recorder
	id       string
}

func (c tracedConn) OpenStream(ctx context.Context) (transport.Stream, error) {
	s, err := c.Conn.OpenStream(ctx)
	if err != nil {
		return nil, err
	}
	if seq, ok := ctx.Value(callKey{}).(int); ok {
		id := s.(interface{ StreamID() quic.StreamID }).StreamID()
		c.recorder.record(event{Name: "quic_stream", Seq: seq, Connection: c.id, Stream: int64(id)})
	}
	return s, nil
}
