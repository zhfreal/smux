package smux

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/sing/common/buf"
)

func TestAllocatorPutSmallCapacitiesNoPanic(t *testing.T) {
	for _, size := range []int{0, 1, 2, 4, 8, 16, 32, 33} {
		b := make([]byte, size)
		if err := defaultAllocator.Put(&b); err == nil {
			t.Fatalf("expected error for cap %d", size)
		}
	}
	if err := defaultAllocator.Put(nil); err == nil {
		t.Fatalf("expected error for nil buffer")
	}
}

func TestStreamWriteTimeoutPooledBufferIsolation(t *testing.T) {
	p1, p2 := net.Pipe()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	sess, err := Client(p1, cfg)
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	defer sess.Close()
	defer p2.Close()

	var acceptedMu sync.Mutex
	var wire bytes.Buffer
	drainDone := make(chan struct{})
	// First read only the cmdSYN header (8 bytes), then pause before draining further so sendLoop blocks in p1.Write.
	synRead := make(chan struct{})
	proceedRead := make(chan struct{})
	go func() {
		defer close(drainDone)
		var hdr [8]byte
		_, _ = io.ReadFull(p2, hdr[:])
		close(synRead)
		<-proceedRead
		_, _ = io.Copy(&wire, p2)
		acceptedMu.Lock()
		acceptedMu.Unlock()
	}()

	s, err := sess.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	<-synRead

	// First write blocks sendLoop inside net.Pipe().Write because peer isn't reading yet.
	firstDone := make(chan error, 1)
	go func() {
		_, wErr := s.Write([]byte("BLOCKING_FIRST"))
		firstDone <- wErr
	}()
	time.Sleep(20 * time.Millisecond)

	// Second write uses a pooled buffer with a short write deadline. It enters s.shaper/s.sq, then times out!
	pooled := buf.NewSize(256)
	_, _ = pooled.WriteString("REAL_PAYLOAD")
	_ = s.SetWriteDeadline(time.Now().Add(20 * time.Millisecond))
	n, wErr := s.Write(pooled.Bytes())
	if !errors.Is(wErr, ErrTimeout) {
		t.Fatalf("expected ErrTimeout, got n=%d err=%v", n, wErr)
	}

	// Simulate immediate buffer reuse by another tenant in the same process.
	copy(pooled.Bytes(), "CANARY_SECRET")
	pooled.Release()

	// Unblock peer and drain all frames.
	close(proceedRead)
	<-firstDone
	_ = s.Close()
	_ = sess.Close()
	_ = p2.Close()
	<-drainDone

	if bytes.Contains(wire.Bytes(), []byte("CANARY_SECRET")) {
		t.Fatalf("use-after-free leaked reused buffer contents onto wire: %q", wire.Bytes())
	}
}

func TestMaxIncomingStreamsLimit(t *testing.T) {
	cConn, sConn := net.Pipe()
	defer cConn.Close()
	defer sConn.Close()

	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	cfg.MaxIncomingStreams = 4
	srv, err := Server(sConn, cfg)
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	defer srv.Close()

	// Drain server outbound FINs so recvLoop never blocks.
	finCount := 0
	var finMu sync.Mutex
	go func() {
		var hdr [headerSize]byte
		for {
			if _, rErr := io.ReadFull(cConn, hdr[:]); rErr != nil {
				return
			}
			if hdr[1] == cmdFIN {
				finMu.Lock()
				finCount++
				finMu.Unlock()
			}
		}
	}()

	// Send 10 cmdSYN frames without calling AcceptStream on server.
	for sid := uint32(1); sid <= 19; sid += 2 {
		var hdr [headerSize]byte
		hdr[0] = byte(cfg.Version)
		hdr[1] = cmdSYN
		binary.LittleEndian.PutUint16(hdr[2:], 0)
		binary.LittleEndian.PutUint32(hdr[4:], sid)
		if _, err := cConn.Write(hdr[:]); err != nil {
			t.Fatalf("Write SYN: %v", err)
		}
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		finMu.Lock()
		fc := finCount
		finMu.Unlock()
		if fc >= 6 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := srv.NumStreams(); got > 4 {
		t.Fatalf("expected NumStreams <= 4, got %d", got)
	}
	finMu.Lock()
	fc := finCount
	finMu.Unlock()
	if fc < 6 {
		t.Fatalf("expected at least 6 rejected FINs, got %d", fc)
	}
}

func TestWriteV2ReportsPartialSentOnMalformedUpdateOrFin(t *testing.T) {
	cConn, sConn := net.Pipe()
	defer cConn.Close()
	defer sConn.Close()

	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	sess, err := Client(cConn, cfg)
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	defer sess.Close()

	go func() {
		var hdr [headerSize]byte
		for {
			if _, rErr := io.ReadFull(sConn, hdr[:]); rErr != nil {
				return
			}
			length := int(binary.LittleEndian.Uint16(hdr[2:]))
			if length > 0 {
				_, _ = io.CopyN(io.Discard, sConn, int64(length))
			}
			if hdr[1] == cmdPSH {
				// Reply with a malformed cmdUPD claiming more consumed bytes than written.
				var upd [headerSize + szCmdUPD]byte
				upd[0] = 2
				upd[1] = cmdUPD
				binary.LittleEndian.PutUint16(upd[2:], szCmdUPD)
				binary.LittleEndian.PutUint32(upd[4:], binary.LittleEndian.Uint32(hdr[4:]))
				binary.LittleEndian.PutUint32(upd[8:], 1<<20) // peerConsumed >> numWritten
				binary.LittleEndian.PutUint32(upd[12:], 65536)
				_, _ = sConn.Write(upd[:])
			}
		}
	}()

	s, err := sess.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	defer s.Close()

	// Write > initialPeerWindow (256KB) so writeV2 sends initial window then waits on cmdUPD.
	payload := make([]byte, initialPeerWindow+1024)
	n, wErr := s.Write(payload)
	if !errors.Is(wErr, ErrConsumed) {
		t.Fatalf("expected ErrConsumed, got n=%d err=%v", n, wErr)
	}
	if n != initialPeerWindow {
		t.Fatalf("expected partial sent=%d before ErrConsumed, got %d", initialPeerWindow, n)
	}
}

type readErrWriteBlockConn struct {
	readErr  error
	writeCh  chan struct{}
	closeCh  chan struct{}
	closeOnce sync.Once
}

func (c *readErrWriteBlockConn) Read(b []byte) (int, error) {
	return 0, c.readErr
}

func (c *readErrWriteBlockConn) Write(b []byte) (int, error) {
	select {
	case <-c.writeCh:
		return 0, net.ErrClosed
	case <-c.closeCh:
		return 0, net.ErrClosed
	}
}

func (c *readErrWriteBlockConn) Close() error {
	c.closeOnce.Do(func() { close(c.closeCh) })
	return nil
}

func (c *readErrWriteBlockConn) LocalAddr() net.Addr                { return nil }
func (c *readErrWriteBlockConn) RemoteAddr() net.Addr               { return nil }
func (c *readErrWriteBlockConn) SetDeadline(t time.Time) error      { return nil }
func (c *readErrWriteBlockConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *readErrWriteBlockConn) SetWriteDeadline(t time.Time) error { return nil }

func TestSessionReadErrorExitsLoopsAndUnblocksWritesWithoutClose(t *testing.T) {
	errRead := errors.New("injected read error")
	conn := &readErrWriteBlockConn{
		readErr: errRead,
		writeCh: make(chan struct{}),
		closeCh: make(chan struct{}),
	}
	defer conn.Close()

	baseG := runtime.NumGoroutine()
	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	sess, err := Server(conn, cfg)
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	// Intentionally do NOT call sess.Close() until after verifying loops & writes unblock.

	writeErrCh := make(chan error, 1)
	go func() {
		_, wErr := sess.writeFrameInternal(newFrame(byte(cfg.Version), cmdNOP, 0), nil, CLSCTRL)
		writeErrCh <- wErr
	}()

	select {
	case wErr := <-writeErrCh:
		if !errors.Is(wErr, errRead) {
			t.Fatalf("expected injected read error from writeFrameInternal, got %v", wErr)
		}
	case <-time.After(time.Second):
		t.Fatal("writeFrameInternal hung after socket read error")
	}

	// Verify recvLoop, shaperLoop, and sendLoop all exited without sess.Close().
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseG+1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseG+1 {
		t.Fatalf("goroutine leak after socket read error: base=%d now=%d", baseG, got)
	}
	_ = sess.Close()
}

type readBlockWriteErrConn struct {
	writeErr  error
	closeCh   chan struct{}
	closeOnce sync.Once
}

func (c *readBlockWriteErrConn) Read(b []byte) (int, error) {
	<-c.closeCh
	return 0, io.EOF
}

func (c *readBlockWriteErrConn) Write(b []byte) (int, error) {
	return 0, c.writeErr
}

func (c *readBlockWriteErrConn) Close() error {
	c.closeOnce.Do(func() { close(c.closeCh) })
	return nil
}

func (c *readBlockWriteErrConn) LocalAddr() net.Addr                { return nil }
func (c *readBlockWriteErrConn) RemoteAddr() net.Addr               { return nil }
func (c *readBlockWriteErrConn) SetDeadline(t time.Time) error      { return nil }
func (c *readBlockWriteErrConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *readBlockWriteErrConn) SetWriteDeadline(t time.Time) error { return nil }

func TestSessionWriteErrorUnblocksAcceptAndStreamRead(t *testing.T) {
	errWrite := errors.New("injected write error")
	conn := &readBlockWriteErrConn{
		writeErr: errWrite,
		closeCh:  make(chan struct{}),
	}
	defer conn.Close()

	cfg := DefaultConfig()
	cfg.KeepAliveDisabled = true
	sess, err := Server(conn, cfg)
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	defer sess.Close()

	// Seed a stream on the session before write error occurs.
	st := newStream(1, cfg.MaxFrameSize, sess)
	sess.streamLock.Lock()
	sess.streams[1] = st
	sess.streamLock.Unlock()
	streamWrapper := &Stream{stream: st}

	acceptErrCh := make(chan error, 1)
	go func() {
		_, aErr := sess.AcceptStream()
		acceptErrCh <- aErr
	}()

	readErrCh := make(chan error, 1)
	go func() {
		var buf [16]byte
		_, rErr := streamWrapper.Read(buf[:])
		readErrCh <- rErr
	}()

	// Trigger write error via a control frame write.
	_, wErr := sess.writeFrameInternal(newFrame(byte(cfg.Version), cmdNOP, 0), nil, CLSCTRL)
	if !errors.Is(wErr, errWrite) {
		t.Fatalf("expected injected write error, got %v", wErr)
	}

	select {
	case aErr := <-acceptErrCh:
		if !errors.Is(aErr, errWrite) {
			t.Fatalf("expected AcceptStream to return write error, got %v", aErr)
		}
	case <-time.After(time.Second):
		t.Fatal("AcceptStream hung after socket write error")
	}

	select {
	case rErr := <-readErrCh:
		if !errors.Is(rErr, errWrite) {
			t.Fatalf("expected Stream.Read to return write error, got %v", rErr)
		}
	case <-time.After(time.Second):
		t.Fatal("Stream.Read hung after socket write error")
	}
}
