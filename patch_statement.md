# Codebase Change Statement: smux

**Current Codebase:** `zhfreal/smux` (`meta-patched`)  
**Original Upstream Baseline:** `MetaCubeX/smux` (Branch `meta`, Tag `meta-v1.5.50`, Commit `d0c8756d3141ce2c9aa1046df6a93985441c6033`)  
**Repository Location:** `./smux-mine`  
**Supported Targets:** Windows (`386`, `amd64`, `arm64`), Linux (`386`, `amd64`, `arm` `GOARM=5,6,7`, `arm64`), macOS (`darwin/amd64`, `darwin/arm64`)

---

### Executive Summary

This document describes the complete delta between `zhfreal/smux` and the upstream baseline `MetaCubeX/smux @ meta-v1.5.50` (`d0c8756d3141ce2c9aa1046df6a93985441c6033`).

The modifications cover pooled buffer/heap safety, use-after-free prevention on timed-out writes, incoming stream limits, stream backing-array reclamation, partial write accounting, 32-bit test portability, and dependency alignment (`go 1.26.0`, `golang.org/x/sys v0.50.0`, and `github.com/metacubex/sing v0.5.9` replaced with `github.com/zhfreal/sing v0.5.10-0.20261222071420-27cd7a237eec`).

---

## New Features

None beyond upstream `MetaCubeX/smux @ meta-v1.5.50` (aside from the `Config.MaxIncomingStreams` resource-limit knob described under Bugfixes).

---

## Bugfixes

### 1. Allocator Size & Capacity Guards (`alloc.go`)
* Guarded `(*Allocator).Get(size)` for `size <= 0` (returning an empty `&[]byte{}`) and `(*Allocator).Put(buffer)` for `buffer == nil || cap(*buffer) < 64 || cap(*buffer) > 65536`, preventing panics when undersized, oversized, or nil slices are passed to `buf.DefaultAllocator`.

### 2. Pooled Write Isolation, Drain Cleanup & Stream Limits (`mux.go`, `session.go`)
* Added `Config.MaxIncomingStreams` (defaulting to `defaultMaxIncomingStreams = 1024`) and tracked active peer-initiated streams via `numIncomingStreams`/`stream.isIncoming` in `(*Session).recvLoop` and `streamClosed`, rejecting excess incoming `cmdSYN` frames with a non-blocking `cmdFIN` without counting locally opened streams against the incoming cap.
* Copied outbound frame payloads in `(*Session).writeFrameInternal` into allocator-owned buffers (`writeRequest.dataBuf`) so `sendLoop` never reads caller-owned or pooled memory after a write timeout or session close, and returned `dataBuf` to `defaultAllocator` on abort paths, `shaperLoop` exit, `sendLoop` exit, and after frame transmission.
* Propagated `chSocketReadError`, `chSocketWriteError`, and `chProtoError` across `shaperLoop`, `sendLoop`, `keepalive`, `OpenStream`, `AcceptStream`, `recvLoop` bucket wait, `writeFrameInternal`, `stream.waitRead`, and `stream.writeV2`, and closed `s.conn` on write errors in `sendLoop` so `recvLoop` and callers unblock and exit promptly on transport failure without requiring an explicit `Session.Close()`.

### 3. Pooled `shaperHeap` Reuse (`shaper.go`)
* Added `shaperHeapPool` (`sync.Pool`, initial capacity 8) in `(*shaperQueue).Push` and `(*shaperQueue).Pop` (returning emptied heaps with `cap(*h) <= 256` after `(*h)[:0]`), reducing per-stream heap allocations during multiplexing.

### 4. Stream Buffer Reclamation & Write Accounting (`stream.go`)
* Cleared `s.heads[0] = nil` (and `s.buffers[0] = nil` in `writeToV1`/`writeToV2`) on dequeue in `tryReadV1`, `tryReadV2`, `writeToV1`, and `writeToV2`, resetting `s.buffers = nil; s.heads = nil` when empty so consumed stream queues do not pin backing arrays.
* Updated `writeV1` and `writeV2` to accumulate `s.numWritten` and `sent` using the actual written count `n`/`nw` only when `> 0` instead of adding `size` unconditionally on failed writes, and preserved `sent` on `ErrConsumed` and `io.EOF` returns in `writeV2`.

### 5. 32-Bit Test Portability (`mux_test.go`)
* Guarded `MaxReceiveBuffer > math.MaxInt32` validation cases with `math.MaxInt > math.MaxInt32` and a non-constant `uint64` conversion so the test suite compiles cleanly on 32-bit architectures (`386`, `arm`).

---

### Modified and Added Files Matrix

| File Path | Status | Category | Summary of Delta Relative to Upstream `meta-v1.5.50` (`d0c8756d`) |
| :--- | :--- | :--- | :--- |
| `alloc.go` | **Modified** | Bugfix | `size <= 0` and `cap(*buffer) < 64 \|\| cap(*buffer) > 65536` guards in `Allocator.Get`/`Put`. |
| `mux.go` | **Modified** | Bugfix | Added `Config.MaxIncomingStreams` option and default (`1024`). |
| `mux_test.go` | **Modified** | Bugfix | Guarded `MaxReceiveBuffer > math.MaxInt32` test cases with `math.MaxInt > math.MaxInt32` for 32-bit compilation. |
| `session.go` | **Modified** | Bugfix | Tracked incoming-only streams via `numIncomingStreams` against `maxIncomingStreams` on `cmdSYN`, isolated `writeFrameInternal` payloads in `dataBuf`, added `shaperLoop`/`sendLoop` drain cleanup, closed `s.conn` on `sendLoop` write errors, and propagated read/write/proto error channels across session loops, `OpenStream`, and `AcceptStream`. |
| `shaper.go` | **Modified** | Bugfix | Added `shaperHeapPool` (`cap(*h) <= 256` return cap) in `shaperQueue`. |
| `stream.go` | **Modified** | Bugfix | Added `isIncoming` tracking for `MaxIncomingStreams`, nil-cleared dequeued slots/slices, fixed `numWritten`/`sent` partial write accounting in `writeV1`/`writeV2`, and propagated `chSocketWriteError`/`chSocketReadError`/`chProtoError` in `waitRead`/`writeV2`. |
| `security_test.go` | **Added** | Testing | Regression tests for `Allocator.Put` bounds, timed-out pooled-buffer isolation, `MaxIncomingStreams`, `writeV2` partial `sent` reporting, and socket error loop/caller wakeup. |
| `go.mod` / `go.sum` | **Modified** | Dependencies | Updated toolchain to `go 1.26.0`, `golang.org/x/sys v0.50.0`, and replaced `github.com/metacubex/sing` (`v0.5.9`) with `github.com/zhfreal/sing v0.5.10-0.20261222071420-27cd7a237eec`. |
