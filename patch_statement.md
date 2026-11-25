# Codebase Change Statement: smux

**Current Codebase:** `zhfreal/smux` (`meta-patched`, Tag: `v1.5.50+patch3`)  
**Original Upstream Baseline:** `MetaCubeX/smux` (Branch `meta`, Tag: `meta-v1.5.50`, Commit `d0c8756d3141ce2c9aa1046df6a93985441c6033`)  
**Repository Location:** `./smux-mine`  
**Status:** Production-Ready, Verified (`go build ./...`, `go vet ./...`, and `go test -race` passing)

---

## 1. Executive Summary

This document records the delta between `zhfreal/smux @ meta-patched` and the upstream baseline `MetaCubeX/smux @ meta-v1.5.50` (`d0c8756d`).

The modifications cover pooled buffer/heap safety, stream backing-array retention cleanup, and online dependency alignment with `zhfreal/sing`.

---

## 2. Bug Fixes & Memory Remediations

### 2.1 Allocator Size & Capacity Guards (`alloc.go`)
* Guarded `Allocator.Get(size)` for `size <= 0` (returning an empty `&[]byte{}`) and `Allocator.Put(buffer)` for `buffer == nil || cap(*buffer) == 0`, preventing zero-capacity slices from entering `buf.DefaultAllocator`.

### 2.2 Pooled `shaperHeap` Reuse (`shaper.go`)
* Added `shaperHeapPool` (`sync.Pool`, initial capacity 8) in `shaperQueue.Push` and `Pop` (returning emptied heaps with `cap(*h) <= 256` after `(*h)[:0]`), eliminating per-stream heap allocations under bursty multiplexing.

### 2.3 Stream Buffer & Head Backing-Array Reclamation (`stream.go`)
* Cleared `s.heads[0] = nil` (and `s.buffers[0] = nil` in `writeToV1`/`writeToV2`) on dequeue in `tryReadV1`, `tryReadV2`, `writeToV1`, and `writeToV2`, and reset `s.buffers = nil; s.heads = nil` whenever `len(s.buffers) == 0` so consumed stream queues do not pin backing arrays in memory.

---

## 3. Modified Files Matrix

| File Path | Status | Change Category | Summary of Delta Relative to Upstream `meta-v1.5.50` (`d0c8756d`) |
| :--- | :--- | :--- | :--- |
| `alloc.go` | **Modified** | **Safety / Bugfix** | `size <= 0` and `cap(*buffer) == 0` guards in `Allocator.Get`/`Put`. |
| `shaper.go` | **Modified** | **Performance / Memory** | Added `shaperHeapPool` (`cap(*h) <= 256` return cap) in `shaperQueue`. |
| `stream.go` | **Modified** | **Memory Leak Fix** | Nil-clears dequeued `s.buffers`/`s.heads` slots and resets empty slices to `nil`. |
| `go.mod` / `go.sum` | **Modified** | **Dependencies** | Updated Go toolchain to `go 1.26.0`, `golang.org/x/sys v0.50.0`, and replaced `github.com/metacubex/sing` with `github.com/zhfreal/sing v0.5.10-0.20261125005639-d6d53d30c901`. |
