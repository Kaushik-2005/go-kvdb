package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go-kvdb/internal/protocol"
	"go-kvdb/internal/resource"
)

const transportProcessEnv = "GOKVDB_TRANSPORT_PROCESS_HELPER"

type transportProcessEvent struct {
	Stage        string
	NodeID       uint64
	Address      string
	PID          int
	OwnedBytes   uint64
	Reservations uint64
}

type transportProcessConfig struct {
	ParentAddress string
}

func TestTransportProcessesEchoAndPeerRestart(t *testing.T) {
	peer2 := startTransportProcess(t, 2, "127.0.0.1:0")
	peer3 := startTransportProcess(t, 3, "127.0.0.1:0")
	budget := frameBudget(t, 8*protocol.MaxFrameSize, 4096)
	opts := DefaultOptions(budget)
	opts.LocalID = 1
	opts.Peers = []PeerConfig{
		{NodeID: 2, Address: peer2.address},
		{NodeID: 3, Address: peer3.address},
	}
	local := startEndpointForTest(t, opts)
	parentAddress, err := local.Addr()
	if err != nil {
		t.Fatal(err)
	}
	peer2.configure(t, parentAddress)
	peer3.configure(t, parentAddress)
	for _, peerID := range []uint64{2, 3} {
		for _, payload := range [][]byte{
			nil, {0, 0xff, 1}, bytes.Repeat([]byte{0xa5}, protocol.MaxPayloadSize),
		} {
			assertProcessEcho(t, local, peerID, payload)
		}
	}
	first2 := local.outbound[2].conn
	first3 := local.outbound[3].conn
	results := make(chan error, 2)
	for _, peerID := range []uint64{2, 3} {
		go func(peerID uint64) {
			for request := 0; request < 8; request++ {
				payload := []byte(fmt.Sprintf("peer=%d request=%d", peerID, request))
				dst := make([]byte, len(payload))
				n, err := local.Echo(context.Background(), peerID, payload, dst)
				if err != nil || n != len(payload) || !bytes.Equal(dst, payload) {
					results <- fmt.Errorf("peer %d request %d: n=%d error=%v",
						peerID, request, n, err)
					return
				}
			}
			results <- nil
		}(peerID)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("concurrent process exchanges did not finish")
		}
	}
	if local.outbound[2].conn != first2 || local.outbound[3].conn != first3 {
		t.Fatal("healthy process exchanges did not reuse connections")
	}
	oldAddress := peer2.address
	peer2.crash(t)
	dst := []byte{0xcc, 0xcc}
	n, err := local.Echo(context.Background(), 2, []byte{1}, dst)
	var failure *ExchangeError
	if n != 0 || !errors.As(err, &failure) || failure.Err == nil {
		t.Fatalf("dead peer call: n=%d error=%v", n, err)
	}
	if !bytes.Equal(dst, []byte{0xcc, 0xcc}) {
		t.Fatal("failed process exchange modified destination")
	}
	if local.outbound[2].conn != nil {
		t.Fatal("dead peer connection remained cached")
	}
	assertProcessEcho(t, local, 3, []byte("other peer remains available"))
	restarted := startTransportProcess(t, 2, oldAddress)
	restarted.configure(t, parentAddress)
	if restarted.address != oldAddress {
		t.Fatal("restarted peer changed its configured address")
	}
	// Explicit caller retries only while admission reports reconnect backoff.
	// The endpoint itself never automatically replays an RPC.
	payload := []byte("after peer restart")
	deadline := time.Now().Add(10 * time.Second)
	for {
		reply := bytes.Repeat([]byte{0xcc}, len(payload))
		n, err := local.Echo(context.Background(), 2, payload, reply)
		if errors.Is(err, ErrReconnectBackoff) {
			if time.Now().After(deadline) {
				t.Fatal("reconnect backoff did not expire")
			}
			timer := time.NewTimer(10 * time.Millisecond)
			<-timer.C
			continue
		}
		if err != nil || n != len(payload) || !bytes.Equal(reply, payload) {
			t.Fatalf("restarted peer: n=%d error=%v", n, err)
		}
		break
	}
	if local.outbound[2].conn == first2 || local.outbound[2].backoff != 0 {
		t.Fatal("restart did not replace connection and reset backoff")
	}
	assertProcessEcho(t, local, 2, []byte("reconnected stream reused"))
	restarted.stop(t)
	peer3.stop(t)
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}
	assertFrameBudget(t, budget, 0, 0)
}

func assertProcessEcho(t *testing.T, endpoint *Endpoint, peerID uint64, payload []byte) {
	t.Helper()
	dst := bytes.Repeat([]byte{0xcc}, len(payload)+3)
	n, err := endpoint.Echo(context.Background(), peerID, payload, dst)
	if err != nil || n != len(payload) || !bytes.Equal(dst[:len(payload)], payload) ||
		!bytes.Equal(dst[len(payload):], []byte{0xcc, 0xcc, 0xcc}) {
		t.Fatalf("peer=%d n=%d payload length=%d error=%v", peerID, n, len(payload), err)
	}
}

func TestTransportProcessHelper(t *testing.T) {
	if os.Getenv(transportProcessEnv) != "1" {
		t.Skip("subprocess helper")
	}
	separator := -1
	for i, argument := range os.Args {
		if argument == "--" {
			separator = i
			break
		}
	}
	if separator < 0 || len(os.Args[separator+1:]) != 2 {
		t.Fatal("expected node ID and listen address")
	}
	args := os.Args[separator+1:]
	nodeID, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || nodeID == 0 {
		t.Fatal("invalid helper node ID")
	}
	listener, err := net.Listen("tcp", args[1])
	if err != nil {
		t.Fatal(err)
	}
	ownsListener := true
	defer func() {
		if ownsListener {
			_ = listener.Close()
		}
	}()
	publish := func(stage string, budget *resource.Budget) {
		t.Helper()
		event := transportProcessEvent{
			Stage: stage, NodeID: nodeID,
			Address: listener.Addr().String(), PID: os.Getpid(),
		}
		if budget != nil {
			event.OwnedBytes = budget.UsedBytes()
			event.Reservations = budget.Outstanding()
		}
		if err := json.NewEncoder(os.Stdout).Encode(event); err != nil {
			t.Fatal(err)
		}
	}
	publish("bound", nil)
	var config transportProcessConfig
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 4096)).Decode(&config); err != nil {
		t.Fatal(err)
	}
	budget, err := resource.NewBudget(8*protocol.MaxFrameSize, 4096)
	if err != nil {
		t.Fatal(err)
	}
	opts := DefaultOptions(budget)
	opts.LocalID = nodeID
	opts.ListenAddress = listener.Addr().String()
	opts.Peers = []PeerConfig{{NodeID: 1, Address: config.ParentAddress}}
	endpoint, err := listenWith(opts, func(string, string) (net.Listener, error) {
		return listener, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ownsListener = false
	defer endpoint.Close()
	publish("ready", budget)
	// EOF on the parent-owned stdin pipe requests graceful shutdown.
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
	if err := endpoint.Close(); err != nil {
		t.Fatal(err)
	}
	if budget.UsedBytes() != 0 || budget.Outstanding() != 0 {
		t.Fatal("child endpoint leaked reservations")
	}
	publish("stopped", budget)
}

type transportProcess struct {
	cmd     *exec.Cmd
	input   io.WriteCloser
	cancel  context.CancelFunc
	nodeID  uint64
	address string
	events  chan transportProcessEvent
	log     *transportProcessLog

	done      chan struct{}
	waitErr   error // Published by closing done.
	inputOnce sync.Once
}

func startTransportProcess(t *testing.T, nodeID uint64, address string) *transportProcess {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	cmd := exec.CommandContext(ctx, executable,
		"-test.run=^TestTransportProcessHelper$", "-test.timeout=80s",
		"--", strconv.FormatUint(nodeID, 10), address)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, transportProcessEnv+"=") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, transportProcessEnv+"=1")
	input, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	process := &transportProcess{
		cmd: cmd, input: input, cancel: cancel, nodeID: nodeID,
		events: make(chan transportProcessEvent, 8),
		log:    &transportProcessLog{}, done: make(chan struct{}),
	}
	cmd.Stdout = &transportProcessOutput{events: process.events, log: process.log}
	cmd.Stderr = process.log
	if err := cmd.Start(); err != nil {
		_ = input.Close()
		cancel()
		t.Fatal(err)
	}
	go func() {
		process.waitErr = cmd.Wait()
		close(process.done)
	}()
	t.Cleanup(func() { process.cleanup(t) })
	event := process.stage(t, "bound")
	if event.NodeID != nodeID || event.Address == "" ||
		event.PID != cmd.Process.Pid || event.PID == os.Getpid() {
		t.Fatalf("invalid child binding announcement: %+v", event)
	}
	process.address = event.Address
	return process
}

func (p *transportProcess) configure(t *testing.T, parentAddress string) {
	t.Helper()
	if err := json.NewEncoder(p.input).Encode(transportProcessConfig{
		ParentAddress: parentAddress,
	}); err != nil {
		t.Fatal(err)
	}
	event := p.stage(t, "ready")
	if event.NodeID != p.nodeID || event.Address != p.address {
		t.Fatalf("invalid child readiness: %+v", event)
	}
}

func (p *transportProcess) stage(t *testing.T, want string) transportProcessEvent {
	t.Helper()
	var event transportProcessEvent
	select {
	case event = <-p.events:
	case <-p.done:
		select {
		case event = <-p.events:
		default:
			t.Fatalf("child exited before %s: %v\n%s", want, p.waitErr, p.log.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("child did not announce %s\n%s", want, p.log.String())
	}
	if event.Stage != want {
		t.Fatalf("child stage=%q want=%q\n%s", event.Stage, want, p.log.String())
	}
	return event
}

func (p *transportProcess) closeInput() {
	p.inputOnce.Do(func() { _ = p.input.Close() })
}

func (p *transportProcess) stop(t *testing.T) {
	t.Helper()
	p.closeInput()
	event := p.stage(t, "stopped")
	if event.OwnedBytes != 0 || event.Reservations != 0 {
		t.Fatalf("child retained ownership: %+v", event)
	}
	p.wait(t)
	if p.waitErr != nil {
		t.Fatalf("child graceful exit: %v\n%s", p.waitErr, p.log.String())
	}
}

func (p *transportProcess) crash(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	p.wait(t)
	p.closeInput()
	var exitError *exec.ExitError
	if !errors.As(p.waitErr, &exitError) {
		t.Fatalf("expected abrupt child termination: %v\n%s", p.waitErr, p.log.String())
	}
}

func (p *transportProcess) wait(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("child did not exit\n%s", p.log.String())
	}
}

func (p *transportProcess) cleanup(t *testing.T) {
	t.Helper()
	defer p.cancel()
	select {
	case <-p.done:
		return
	default:
	}
	p.closeInput()
	select {
	case <-p.done:
		if p.waitErr != nil {
			t.Errorf("child cleanup exit: %v\n%s", p.waitErr, p.log.String())
		}
	case <-time.After(5 * time.Second):
		_ = p.cmd.Process.Kill()
		p.wait(t)
		t.Error("child required forced cleanup")
	}
}

// Logs retain at most 64 KiB across concurrent stdout/stderr delivery.
type transportProcessLog struct {
	mu   sync.Mutex
	data []byte
}

func (l *transportProcessLog) Write(src []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	remaining := 64*1024 - len(l.data)
	if remaining > len(src) {
		remaining = len(src)
	}
	l.data = append(l.data, src[:remaining]...)
	return len(src), nil
}

func (l *transportProcessLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return string(l.data)
}

// Parse bounded JSON event lines while draining all child output.
type transportProcessOutput struct {
	mu       sync.Mutex
	line     []byte
	dropping bool
	events   chan transportProcessEvent
	log      *transportProcessLog
}

func (w *transportProcessOutput) Write(src []byte) (int, error) {
	_, _ = w.log.Write(src)
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, b := range src {
		if b == '\n' {
			if !w.dropping {
				var event transportProcessEvent
				if json.Unmarshal(w.line, &event) == nil && event.Stage != "" {
					select {
					case w.events <- event:
					default:
						// A broken helper cannot block output draining.
					}
				}
			}
			w.line = w.line[:0]
			w.dropping = false
			continue
		}
		if !w.dropping {
			if len(w.line) < 4096 {
				w.line = append(w.line, b)
			} else {
				w.dropping = true
			}
		}
	}
	return len(src), nil
}
