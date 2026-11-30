// Command bench runs the parts of a benchmark (GEN-1).
//
// Usage:
//
//	bench certs -dir DIR [-hosts HOST,...]
//	bench server -transport quic|grpc-h2|grpc-h2-pool|grpc-h3|connect-h2 -addr HOST:PORT -certs DIR
//	bench load -transport quic|grpc-h2|grpc-h2-pool|grpc-h3|connect-h2 -addr HOST:PORT -certs DIR -profile NAME -out FILE
//	           [-loads FILE] [-seed N] [-warmup D] [-duration D] [-timeout D] [-closed N] [-pool-size N]
//	bench run -transport quic|grpc-h2|grpc-h2-pool|grpc-h3|connect-h2 -load NAME [-profile NAME] [-tcp SETUP] [-seed N]
//	          [-warmup D] [-duration D] [-timeout D] [-server-cpus LIST] [-client-cpus LIST]
//	          [-gomaxprocs N] [-profiles FILE] [-loads FILE] [-strict] [-pool-size N] [-out DIR]
//	bench series -matrix FILE [-out DIR] [-strict] [-check=false] [-dry-run]
//	             [-bench BIN] [-testbed BIN]
//
// certs issues a throwaway CA and a server certificate into DIR, for the
// server and its clients to share. server answers the calls of the
// benchmark service on addr with the certificate from DIR; it prints
// "listening on ADDR" once it accepts connections and stops on SIGINT or
// SIGTERM.
//
// load runs the load profile NAME of testbed/scenarios/load.yaml (or of
// -loads FILE) against the server at addr: -warmup of warm-up, then
// -duration of measurement, with the seed -seed. It writes a row per call
// to the CSV file -out (see data/schema.md) and prints a summary; failed
// calls are rows like any other, so it fails only if it cannot run.
// -closed N makes the calls closed-loop on N workers, for comparison. On
// its standard output it prints a line of JSON as each phase of the run
// begins, {"phase":"warmup"}, "measure" and "end", and for the TLS setup of
// the first connection and of any that differs:
// {"tls":{"version":"TLS 1.3","cipher_suite":"...","group":"..."}}.
//
// run makes one run of the benchmark in the network testbed (Linux only,
// no root; see docs/testbed.md): it builds the testbed with the network
// profile -profile of the bundled testbed/scenarios YAML files (or of
// -profiles FILE) and the TCP setup -tcp, starts the server in namespace server on
// CPUs -server-cpus and the load generator with load profile -load in
// namespace client on CPUs -client-cpus, both with GOMAXPROCS=-gomaxprocs
// and GSO of quic-go off (NET-5). The outages of the network profile start
// in the middle of the measurement. It writes calls.csv, meta.json (the
// setup, the environment, the CPU time of the measurement and a summary),
// the logs and the certificates into -out, by default
// out/TIME-TRANSPORT-NETWORK-LOAD-sSEED; data/schema.md describes the
// files. With -strict it refuses to run on a machine not tuned for a
// series. An empty CPU list leaves a process unpinned.
//
// series makes the runs of the matrix FILE, such as
// testbed/scenarios/pilot.yaml (EXP-2, EXP-5): every variant on every
// network and load, in an order shuffled by the seed of the matrix, each
// with bench run into a directory of the series, by default
// out/TIME-NAME. It first checks the testbed against every network of the
// series with testbed check (NET-4), unless -check=false; the testbed
// command is BIN of -testbed, by default testbed next to bench. A run that
// fails is set aside in failed/ and the series goes on. Run again with -out
// DIR, a series resumes: it skips the runs done and makes the others
// (EXP-8). series.json in DIR holds the plan. -strict goes to the checks and
// the runs; -dry-run prints the plan and stops.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/VladimirKhmelev/quic-rpc-go/bench/common"
	"github.com/VladimirKhmelev/quic-rpc-go/bench/loadgen"
	"github.com/VladimirKhmelev/quic-rpc-go/bench/trace"
	"github.com/VladimirKhmelev/quic-rpc-go/internal/certs"
	"github.com/VladimirKhmelev/quic-rpc-go/testbed/netns"
	"github.com/VladimirKhmelev/quic-rpc-go/testbed/scenarios"
)

const usage = `usage:
  bench certs -dir DIR [-hosts HOST,...]
  bench server -transport quic|grpc-h2|grpc-h2-pool|grpc-h3|connect-h2 -addr HOST:PORT -certs DIR
  bench load -transport quic|grpc-h2|grpc-h2-pool|grpc-h3|connect-h2 -addr HOST:PORT -certs DIR -profile NAME -out FILE
             [-loads FILE] [-seed N] [-warmup D] [-duration D] [-timeout D] [-closed N] [-pool-size N]
  bench run -transport quic|grpc-h2|grpc-h2-pool|grpc-h3|connect-h2 -load NAME [-profile NAME] [-tcp SETUP] [-seed N]
            [-warmup D] [-duration D] [-timeout D] [-server-cpus LIST] [-client-cpus LIST]
            [-gomaxprocs N] [-profiles FILE] [-loads FILE] [-strict] [-pool-size N] [-out DIR]
  bench trace [run flags] -out DIR [-drop-one] [-quic-window BYTES]
  bench series -matrix FILE [-out DIR] [-strict] [-check=false] [-dry-run]
               [-bench BIN] [-testbed BIN]
`

func main() {
	code, err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

var errUsage = errors.New("bad arguments")

func run(args []string) (int, error) {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		return 2, nil
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	switch args[0] {
	case "certs":
		dir := fs.String("dir", "", "write the certificates to `DIR`")
		hosts := fs.String("hosts", "localhost,"+netns.ServerAddr.String(), "names and addresses the server certificate is valid for")
		if err := fs.Parse(args[1:]); err != nil {
			return 2, nil // flag has printed the error
		}
		if *dir == "" || fs.NArg() != 0 {
			return 2, fmt.Errorf("%w: certs needs -dir", errUsage)
		}
		b, err := certs.Issue(strings.Split(*hosts, ",")...)
		if err != nil {
			return 1, err
		}
		return 0, b.Write(*dir)
	case "server":
		transport := fs.String("transport", "", "serve with `TRANSPORT`: quic, grpc-h2, grpc-h2-pool, grpc-h3 or connect-h2")
		addr := fs.String("addr", "", "listen on `HOST:PORT`")
		certsDir := fs.String("certs", "", "read the certificates from `DIR`")
		traceDir := fs.String("trace-dir", "", "record diagnostic events in `DIR` (orchestrator)")
		var limits common.MessageLimits
		messageFlags(fs, &limits)
		if err := fs.Parse(args[1:]); err != nil {
			return 2, nil // flag has printed the error
		}
		if *addr == "" || *certsDir == "" || fs.NArg() != 0 {
			return 2, fmt.Errorf("%w: server needs -transport, -addr and -certs", errUsage)
		}
		t, err := common.ParseTransport(*transport)
		if err != nil {
			return 2, fmt.Errorf("%w: %w", errUsage, err)
		}
		limits, err = limits.Resolve()
		if err != nil {
			return 2, fmt.Errorf("%w: %w", errUsage, err)
		}
		return serve(t, *addr, *certsDir, limits, *traceDir)
	case "load":
		var c loadConfig
		fs.BoolVar(&c.phaseAck, "phase-ack", false, "wait for CPU sampling acknowledgements on stdin (orchestrator)")
		fs.StringVar(&c.traceDir, "trace-dir", "", "record diagnostic events in `DIR` (orchestrator)")
		fs.BoolVar(&c.traceStartAck, "trace-start-ack", false, "wait for the single loss rule to be armed (orchestrator)")
		fs.Uint64Var(&c.quicWindow, "quic-window", 0, "fixed client QUIC receive window in bytes (diagnostic only)")
		messageFlags(fs, &c.limits)
		fs.StringVar(&c.transport, "transport", "", "call with `TRANSPORT`: quic, grpc-h2, grpc-h2-pool, grpc-h3 or connect-h2")
		fs.StringVar(&c.addr, "addr", "", "call the server at `HOST:PORT`")
		fs.StringVar(&c.certs, "certs", "", "read the certificates from `DIR`")
		fs.StringVar(&c.profile, "profile", "", "run load profile `NAME`")
		fs.StringVar(&c.loads, "loads", "", "read load profiles from `FILE` instead of the bundled ones")
		fs.StringVar(&c.out, "out", "", "write the calls to the CSV `FILE`")
		fs.Uint64Var(&c.cfg.Seed, "seed", 1, "seed of the schedule")
		fs.DurationVar(&c.cfg.Warmup, "warmup", 5*time.Second, "warm-up before the measurement")
		fs.DurationVar(&c.cfg.Measure, "duration", 30*time.Second, "length of the measurement")
		fs.DurationVar(&c.cfg.Timeout, "timeout", loadgen.DefaultTimeout, "deadline of every call")
		fs.IntVar(&c.cfg.Closed, "closed", 0, "run closed-loop on `N` workers instead of open-loop")
		fs.IntVar(&c.poolSize, "pool-size", 0, "number of connections for grpc-h2-pool (default 4)")
		if err := fs.Parse(args[1:]); err != nil {
			return 2, nil // flag has printed the error
		}
		if c.addr == "" || c.certs == "" || c.profile == "" || c.out == "" || fs.NArg() != 0 {
			return 2, fmt.Errorf("%w: load needs -transport, -addr, -certs, -profile and -out", errUsage)
		}
		if err := checkPoolFlag(fs); err != nil {
			return 2, err
		}
		if c.traceStartAck && (c.traceDir == "" || c.phaseAck) {
			return 2, fmt.Errorf("%w: -trace-start-ack needs -trace-dir and cannot be combined with -phase-ack", errUsage)
		}
		return load(c)
	case "run", "trace":
		var c runConfig
		if args[0] == "trace" {
			c.trace = true
			fs.BoolVar(&c.dropOne, "drop-one", false, "drop one full-sized server response packet after connection setup")
			fs.Uint64Var(&c.quicWindow, "quic-window", 0, "fixed client QUIC receive window in bytes")
		}
		messageFlags(fs, &c.limits)
		fs.StringVar(&c.transport, "transport", "", "serve and call with `TRANSPORT`: quic, grpc-h2, grpc-h2-pool, grpc-h3 or connect-h2")
		fs.StringVar(&c.load, "load", "", "run load profile `NAME`")
		fs.StringVar(&c.network, "profile", netns.None.Name, "apply network profile `NAME`")
		fs.StringVar(&c.tcp, "tcp", string(netns.TCPAligned), "TCP setup of the end hosts: aligned or default")
		fs.Uint64Var(&c.seed, "seed", 1, "seed of the schedule")
		fs.DurationVar(&c.warmup, "warmup", 5*time.Second, "warm-up before the measurement")
		fs.DurationVar(&c.measure, "duration", 30*time.Second, "length of the measurement")
		fs.DurationVar(&c.timeout, "timeout", loadgen.DefaultTimeout, "deadline of every call")
		fs.StringVar(&c.serverCPUs, "server-cpus", "2-3", "pin the server to `LIST` of CPUs")
		fs.StringVar(&c.clientCPUs, "client-cpus", "4-5", "pin the load generator to `LIST` of CPUs")
		fs.IntVar(&c.gomaxprocs, "gomaxprocs", 2, "GOMAXPROCS of the server and the load generator; 0 leaves Go's default")
		fs.StringVar(&c.profiles, "profiles", "", "read network profiles from `FILE` instead of the bundled ones")
		fs.StringVar(&c.loads, "loads", "", "read load profiles from `FILE` instead of the bundled ones")
		fs.BoolVar(&c.strict, "strict", false, "refuse to run on a machine not tuned for a series (NET-5)")
		fs.IntVar(&c.poolSize, "pool-size", 0, "number of connections for grpc-h2-pool (default 4)")
		fs.StringVar(&c.out, "out", "", "write the run into `DIR`, which must not exist")
		if err := fs.Parse(args[1:]); err != nil {
			return 2, nil // flag has printed the error
		}
		if c.load == "" || fs.NArg() != 0 {
			return 2, fmt.Errorf("%w: %s needs -transport and -load", errUsage, args[0])
		}
		if err := checkPoolFlag(fs); err != nil {
			return 2, err
		}
		return benchRun(c)
	case "series":
		var c seriesConfig
		fs.StringVar(&c.matrix, "matrix", "", "run the series of `FILE`")
		fs.StringVar(&c.out, "out", "", "keep the series in `DIR`; a series already there resumes")
		fs.BoolVar(&c.strict, "strict", false, "refuse to run on a machine not tuned for a series (NET-5)")
		fs.BoolVar(&c.check, "check", true, "check the testbed against every network of the series first (NET-4)")
		fs.BoolVar(&c.dryRun, "dry-run", false, "print the plan of the series and stop")
		fs.StringVar(&c.bench, "bench", "", "make the runs with the bench command `BIN`, this one by default")
		fs.StringVar(&c.testbed, "testbed", "", "check with the testbed command `BIN`, testbed next to bench by default")
		if err := fs.Parse(args[1:]); err != nil {
			return 2, nil // flag has printed the error
		}
		if c.matrix == "" || fs.NArg() != 0 {
			return 2, fmt.Errorf("%w: series needs -matrix", errUsage)
		}
		return benchSeries(c)
	default:
		fmt.Fprint(os.Stderr, usage)
		return 2, nil
	}
}

// runConfig is the command line of run.
type runConfig struct {
	limits                                              common.MessageLimits
	transport, load, network, tcp, profiles, loads, out string
	serverCPUs, clientCPUs                              string
	seed                                                uint64
	warmup, measure, timeout                            time.Duration
	gomaxprocs                                          int
	strict                                              bool
	poolSize                                            int
	trace, dropOne                                      bool
	quicWindow                                          uint64
}

// loadConfig is the command line of load.
type loadConfig struct {
	phaseAck                                    bool
	limits                                      common.MessageLimits
	transport, addr, certs, profile, loads, out string
	cfg                                         loadgen.Config
	poolSize                                    int
	traceDir                                    string
	traceStartAck                               bool
	quicWindow                                  uint64
}

func messageFlags(fs *flag.FlagSet, limits *common.MessageLimits) {
	fs.IntVar(&limits.MaxRecvMsgBytes, "max-recv-msg-bytes", 4<<20, "maximum serialized protobuf message received, in bytes")
	fs.IntVar(&limits.MaxSendMsgBytes, "max-send-msg-bytes", 0, "maximum serialized protobuf message sent, in bytes; 0 is unlimited")
}

// Omission selects the transport default; an explicit size must be positive.
func checkPoolFlag(fs *flag.FlagSet) error {
	var err error
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "pool-size" && f.Value.(flag.Getter).Get().(int) <= 0 {
			err = fmt.Errorf("%w: -pool-size must be positive", errUsage)
		}
	})
	return err
}

func load(c loadConfig) (code int, retErr error) {
	t, err := common.ParseTransport(c.transport)
	if err != nil {
		return 2, fmt.Errorf("%w: %w", errUsage, err)
	}
	options, err := (common.ClientOptions{PoolSize: c.poolSize, MessageLimits: c.limits}).Resolve(t)
	if err != nil {
		return 2, fmt.Errorf("%w: %w", errUsage, err)
	}
	data, err := readFileOr(c.loads, scenarios.Loads)
	if err != nil {
		return 1, err
	}
	profiles, err := loadgen.ParseProfiles(data)
	if err != nil {
		return 1, err
	}
	if c.cfg.Profile, err = loadgen.Lookup(profiles, c.profile); err != nil {
		return 1, err
	}
	b, err := certs.Load(c.certs)
	if err != nil {
		return 1, err
	}
	p, err := b.Pair()
	if err != nil {
		return 1, err
	}
	ev := newEvents(os.Stdout)
	tlsConf := p.Client.Clone()
	tlsConf.VerifyConnection = ev.verify
	var tr *trace.Recorder
	if c.traceDir != "" {
		tr, err = trace.Open(c.traceDir, "client", c.quicWindow)
		if err != nil {
			return 1, err
		}
		defer func() { retErr = errors.Join(retErr, tr.Close()) }()
		tlsConf, err = tr.TLS(tlsConf)
		if err != nil {
			return 1, err
		}
	}
	c.cfg.MessageLimits = options.MessageLimits
	c.cfg.Dial = func() (common.Client, error) { return common.DialTraced(t, c.addr, tlsConf, options, tr) }
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var phaseErr error
	ack := bufio.NewReader(os.Stdin)
	followAck := func() {
		line, err := ack.ReadString('\n')
		if err != nil || line != "ok\n" {
			phaseErr = errors.New("load: missing orchestrator acknowledgement")
			stop()
		}
	}
	if tr != nil {
		var arm sync.Once
		c.cfg.ObserveCall = func(ctx context.Context, seq int, call loadgen.Event) (context.Context, func(uint32)) {
			if c.traceStartAck && call.Kind == loadgen.KindHeavy {
				arm.Do(func() {
					ev.print(event{ArmDrop: true})
					followAck()
				})
			}
			return tr.Begin(ctx, seq, string(call.Kind))
		}
	}
	c.cfg.OnPhase = func(phase loadgen.Phase) {
		ev.phase(phase)
		if c.phaseAck && (phase == loadgen.PhaseMeasure || phase == loadgen.PhaseEnd) {
			followAck()
		}
	}
	records, runErr := loadgen.Run(ctx, c.cfg)
	runErr = errors.Join(runErr, phaseErr)
	if records == nil {
		return 1, runErr
	}
	f, err := os.Create(c.out)
	if err != nil {
		return 1, err
	}
	if err := errors.Join(loadgen.WriteCSV(f, records), f.Close()); err != nil {
		return 1, err
	}
	fmt.Fprint(os.Stderr, loadgen.FormatSummary(loadgen.Summarize(records)))
	return 0, runErr
}

func serve(t common.Transport, addr, certsDir string, limits common.MessageLimits, traceDir string) (code int, retErr error) {
	b, err := certs.Load(certsDir)
	if err != nil {
		return 1, err
	}
	p, err := b.Pair()
	if err != nil {
		return 1, err
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(stop)
	var tr *trace.Recorder
	if traceDir != "" {
		tr, err = trace.Open(traceDir, "server", 0)
		if err != nil {
			return 1, err
		}
		defer func() { retErr = errors.Join(retErr, tr.Close()) }()
	}
	srv, err := common.ListenTraced(t, addr, p.Server, limits, tr)
	if err != nil {
		return 1, err
	}
	fmt.Println("listening on", srv.Addr())
	<-stop
	srv.Stop()
	return 0, nil
}

// networkProfiles reads the network profiles of file, or the bundled ones:
// the profiles and the points of block 1.
func networkProfiles(file string) ([]netns.Profile, error) {
	if file == "" {
		return netns.ParseProfiles(scenarios.Profiles, scenarios.Points, scenarios.LossRTTGrid)
	}
	data, err := os.ReadFile(file) //nolint:gosec // the file the user named
	if err != nil {
		return nil, err
	}
	return netns.ParseProfiles(data)
}

func readFileOr(file string, bundled []byte) ([]byte, error) {
	if file == "" {
		return bundled, nil
	}
	return os.ReadFile(file) //nolint:gosec // the file the user named
}
