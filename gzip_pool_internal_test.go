// Licensed to Elasticsearch B.V. under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Elasticsearch B.V. licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package docappender

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeSmallBulkDocs(t *testing.T, w io.Writer, count int) {
	t.Helper()
	action := []byte(`{"create":{"_index":"logs-test"}}` + "\n")
	body := []byte(`{"message":"hello pooled gzip","n":12345}`)
	newline := []byte("\n")
	for range count {
		_, err := w.Write(action)
		require.NoError(t, err)
		_, err = w.Write(body)
		require.NoError(t, err)
		_, err = w.Write(newline)
		require.NoError(t, err)
	}
}

func freshGzipBytes(t *testing.T, level int, writeFn func(io.Writer)) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, level)
	require.NoError(t, err)
	writeFn(zw)
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

// TestPooledGzipWriterLevelIsolation checks that after the pools are warmed
// with writers of every level, a pooled writer at each level produces exactly
// the bytes of a fresh writer at that level for both single large writes and
// repeated small bulk writes.
func TestPooledGzipWriterLevelIsolation(t *testing.T) {
	levels := []int{gzip.StatelessCompression}
	for level := gzipMinLevel; level <= gzipMaxLevel; level++ {
		levels = append(levels, level)
	}
	levels = append(levels, gzip.UltraCompression)

	largePayload := bytes.Repeat([]byte(`{"message":"hello pooled gzip","n":12345}`+"\n"), 2000)

	cases := []struct {
		name    string
		writeFn func(t *testing.T, w io.Writer)
	}{
		{
			name: "single_large_write",
			writeFn: func(t *testing.T, w io.Writer) {
				_, err := w.Write(largePayload)
				require.NoError(t, err)
			},
		},
		{
			name: "repeated_small_writes",
			writeFn: func(t *testing.T, w io.Writer) {
				// 500 docs * ~75 bytes (~37.5 KiB) crosses multiple 8 KiB bufio
				// flushes plus a partial trailing buffer flushed by Close.
				writeSmallBulkDocs(t, w, 500)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for round := range 3 {
				for _, level := range levels {
					var buf bytes.Buffer
					w := &pooledGzipWriter{level: level, buf: &buf}
					tc.writeFn(t, w)
					if level >= gzipMinLevel && level <= gzipMaxLevel {
						require.NotNil(t, w.entry.bw, "round %d level %d", round, level)
						assert.Equal(t, gzipBufSize, w.entry.bw.Size(), "round %d level %d", round, level)
					} else {
						assert.Nil(t, w.entry.bw, "round %d level %d", round, level)
					}
					require.NoError(t, w.Close())
					got := bytes.Clone(buf.Bytes())
					w.release()

					want := freshGzipBytes(t, level, func(zw io.Writer) {
						tc.writeFn(t, zw)
					})
					assert.Equal(t, want, got, "round %d level %d", round, level)
				}
			}
		})
	}
}

func TestPooledGzipWriterReleaseDetachesBuffer(t *testing.T) {
	// Pin the goroutine and pause GC so sync.Pool returns the exact entry.
	// Under -race, sync.Pool drops 25% of Put calls, so retry until reused.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	cases := []struct {
		name    string
		payload []byte
	}{
		{
			// Stays buffered exclusively inside bw and never touches zw or a.
			name:    "unflushed_in_bw_only",
			payload: []byte("tenant a, never flushed"),
		},
		{
			// Exceeds 8 KiB with a remainder left unflushed inside bw.
			name:    "partially_flushed_with_remainder_in_bw",
			payload: bytes.Repeat([]byte("tenant a line\n"), 700),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var a, b bytes.Buffer
			var entryA, entryB *pooledGzipEntry
			var aLen int
			for range 64 {
				a.Reset()
				wA := &pooledGzipWriter{level: gzip.BestSpeed, buf: &a}
				for offset := 0; offset < len(tc.payload); offset += 32 {
					end := min(offset+32, len(tc.payload))
					_, err := wA.Write(tc.payload[offset:end])
					require.NoError(t, err)
				}
				entryA = wA.entry
				require.NotNil(t, entryA)
				require.NotNil(t, entryA.bw)
				require.Positive(t, entryA.bw.Buffered(), "expected unflushed bytes buffered in bw")
				if len(tc.payload) < gzipBufSize {
					require.Zero(t, a.Len(), "small payload must stay buffered in bw")
				}
				aLen = a.Len()
				wA.release()
				require.Nil(t, wA.entry)
				require.Equal(t, aLen, a.Len(), "release must not flush buffered data to old buffer")

				var err error
				entryB, err = getGzipWriter(gzip.BestSpeed, &b)
				require.NoError(t, err)
				if entryB == entryA {
					break
				}
				putGzipWriter(gzip.BestSpeed, entryB)
			}
			require.Same(t, entryA, entryB, "expected pool to return same entry")

			// Whoever checks the entry out next writes into its own buffer only.
			wB := &pooledGzipWriter{level: gzip.BestSpeed, buf: &b, entry: entryB}
			_, err := wB.Write([]byte("tenant b"))
			require.NoError(t, err)
			require.NoError(t, wB.Close())
			wB.release()
			assert.Equal(t, aLen, a.Len(), "released writer must not write to the old buffer")

			zr, err := gzip.NewReader(&b)
			require.NoError(t, err)
			got, err := io.ReadAll(zr)
			require.NoError(t, err)
			require.NoError(t, zr.Close())
			assert.Equal(t, "tenant b", string(got))
		})
	}
}

func TestPooledGzipWriterOutOfRangeLevel(t *testing.T) {
	var buf bytes.Buffer
	w := &pooledGzipWriter{level: 42, buf: &buf}
	require.NoError(t, w.Close()) // no-op when entry == nil
	_, err := w.Write([]byte("x"))
	require.Error(t, err)
	require.Nil(t, w.entry)
	require.NoError(t, w.Close()) // still a no-op
	w.release()                   // must not panic
}

type failingWriter struct {
	after  int
	writes int
}

func (f *failingWriter) Write(p []byte) (int, error) {
	f.writes++
	if f.after -= len(p); f.after < 0 {
		return 0, errors.New("disk full")
	}
	return len(p), nil
}

// A pooled entry that hits a write, Flush, or Close error is safe to pool:
// release resets both bw and zw onto io.Discard, so the next checkout matches
// a fresh writer byte for byte.
func TestPooledGzipWriterReusableAfterWriteError(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	smallLine := []byte("pooled writers recover after errors\n")
	levels := []int{gzip.BestSpeed, gzip.DefaultCompression, gzip.BestCompression}

	cases := []struct {
		name  string
		cause func(t *testing.T, level int) *pooledGzipEntry
	}{
		{
			// Repeated small writes exceed both the 8 KiB bw buffer and the
			// flate block window, forcing bw to flush into zw and hit the
			// destination error mid-stream during Write.
			name: "write_error_flushing_bw",
			cause: func(t *testing.T, level int) *pooledGzipEntry {
				dst := &failingWriter{after: 100}
				entry, err := getGzipWriter(level, dst)
				require.NoError(t, err)
				w := &pooledGzipWriter{level: level, entry: entry}
				var chunk [64]byte
				var state uint64 = 1
				var werr error
				for range 4000 {
					for i := range chunk {
						state = state*6364136223846793005 + 1442695040888963407
						chunk[i] = byte(state >> 56)
					}
					if _, werr = w.Write(chunk[:]); werr != nil {
						break
					}
				}
				require.Error(t, werr, "level %d", level)
				// Close must also return the sticky bw error without crashing.
				require.Error(t, w.Close(), "level %d", level)
				w.release()
				require.Nil(t, w.entry)
				return entry
			},
		},
		{
			// Small write stays buffered in bw; Close hits the error inside
			// bw.Flush when zw tries to write the 10-byte gzip header.
			name: "close_error_in_bw_flush",
			cause: func(t *testing.T, level int) *pooledGzipEntry {
				dst := &failingWriter{after: 0}
				entry, err := getGzipWriter(level, dst)
				require.NoError(t, err)
				w := &pooledGzipWriter{level: level, entry: entry}
				_, err = w.Write(smallLine)
				require.NoError(t, err, "level %d", level)
				require.Equal(t, len(smallLine), entry.bw.Buffered(), "level %d", level)
				require.Zero(t, dst.writes, "level %d", level)

				require.Error(t, w.Close(), "level %d", level)
				assert.Equal(t, 1, dst.writes, "Close must return immediately on bw.Flush error")
				w.release()
				require.Nil(t, w.entry)
				return entry
			},
		},
		{
			// Allow the 10-byte gzip header during bw.Flush so bw.Flush
			// succeeds and the destination error happens inside zw.Close.
			name: "close_error_in_zw_close",
			cause: func(t *testing.T, level int) *pooledGzipEntry {
				dst := &failingWriter{after: 10}
				entry, err := getGzipWriter(level, dst)
				require.NoError(t, err)
				w := &pooledGzipWriter{level: level, entry: entry}
				_, err = w.Write(smallLine)
				require.NoError(t, err, "level %d", level)
				require.Equal(t, len(smallLine), entry.bw.Buffered(), "level %d", level)

				require.Error(t, w.Close(), "level %d", level)
				assert.Zero(t, entry.bw.Buffered(), "bw.Flush must succeed before zw.Close fails")
				assert.GreaterOrEqual(t, dst.writes, 2, "expected header write then zw.Close failure")
				w.release()
				require.Nil(t, w.entry)
				return entry
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, level := range levels {
				var failedEntry, reusedEntry *pooledGzipEntry
				var got bytes.Buffer
				for range 64 {
					failedEntry = tc.cause(t, level)
					got.Reset()
					var err error
					reusedEntry, err = getGzipWriter(level, &got)
					require.NoError(t, err)
					if reusedEntry == failedEntry {
						break
					}
					putGzipWriter(level, reusedEntry)
				}
				require.Same(t, failedEntry, reusedEntry, "level %d: expected pool to return failed entry", level)

				w := &pooledGzipWriter{level: level, buf: &got, entry: reusedEntry}
				writeSmallBulkDocs(t, w, 300)
				require.NoError(t, w.Close(), "level %d", level)
				w.release()

				want := freshGzipBytes(t, level, func(zw io.Writer) {
					writeSmallBulkDocs(t, zw, 300)
				})
				assert.Equal(t, want, got.Bytes(), "level %d", level)
			}
		})
	}
}

// TestPooledGzipWriterCrossTenantNoLeak verifies that reusing the exact same
// *pooledGzipEntry across two tenants produces byte-for-byte identical
// compressed output to a fresh writer, even when tenant B shares substrings
// with tenant A, both when tenant A stays solely inside bw (< 8 KiB) and when
// tenant A exceeds 64 KiB and populates both flate and bw.
func TestPooledGzipWriterCrossTenantNoLeak(t *testing.T) {
	const shared = "shared-log-prefix-service-checkout-prod-us-east-1 "
	const secretA = "TENANT_A_SECRET_TOKEN_9f86d081884c7d659a2feaa0c55ad015"
	lineA := []byte(shared + secretA + "\n")
	lineB := []byte(shared + "tenant-b-public-event-payload\n")

	// Small payload (< 8 KiB) stays buffered solely in bw; large payload
	// (> 64 KiB, not a multiple of 8 KiB) populates both flate and bw.
	const smallLinesA = 8
	const largeLinesA = 1024
	const linesB = 128

	require.Less(t, smallLinesA*len(lineA), gzipBufSize)
	require.Greater(t, largeLinesA*len(lineA), 64<<10)
	require.NotZero(t, (largeLinesA*len(lineA))%gzipBufSize)

	tenantB := bytes.Repeat(lineB, linesB)

	// Pin the goroutine and pause GC so sync.Pool returns the exact entry.
	// Under -race, sync.Pool intentionally drops 25% of Put calls, so retry
	// until the pool hands back the same *pooledGzipEntry pointer.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	cases := []struct {
		name               string
		linesA             int
		closeBeforeRelease bool
	}{
		{name: "small_unclosed", linesA: smallLinesA, closeBeforeRelease: false},
		{name: "large_closed", linesA: largeLinesA, closeBeforeRelease: true},
		{name: "large_unclosed", linesA: largeLinesA, closeBeforeRelease: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for level := gzipMinLevel; level <= gzipMaxLevel; level++ {
				var bufA, bufB bytes.Buffer
				var entryA, entryB *pooledGzipEntry
				var lenA int
				for range 64 {
					bufA.Reset()
					wA := &pooledGzipWriter{level: level, buf: &bufA}
					for range tc.linesA {
						_, err := wA.Write(lineA)
						require.NoError(t, err)
					}
					entryA = wA.entry
					require.NotNil(t, entryA)
					require.NotNil(t, entryA.bw)
					if tc.closeBeforeRelease {
						require.NoError(t, wA.Close())
					} else {
						require.Positive(t, entryA.bw.Buffered(), "level %d: expected tenant A bytes buffered in bw", level)
						if tc.linesA == smallLinesA {
							require.Zero(t, bufA.Len(), "level %d: small unclosed tenant A must stay only in bw", level)
						} else {
							require.Positive(t, bufA.Len(), "level %d: large unclosed tenant A must also populate flate output", level)
						}
					}
					lenA = bufA.Len()
					wA.release()

					bufB.Reset()
					var err error
					entryB, err = getGzipWriter(level, &bufB)
					require.NoError(t, err)
					if entryB == entryA {
						break
					}
					putGzipWriter(level, entryB)
				}
				require.Same(t, entryA, entryB, "level %d: expected pool to return same entry", level)
				require.Same(t, entryA.zw, entryB.zw)
				require.Same(t, entryA.bw, entryB.bw)

				wB := &pooledGzipWriter{level: level, buf: &bufB, entry: entryB}
				for range linesB {
					_, err := wB.Write(lineB)
					require.NoError(t, err)
				}
				require.NoError(t, wB.Close())
				wB.release()

				// Tenant A's buffer must not be modified after release.
				assert.Equal(t, lenA, bufA.Len(), "level %d", level)

				// Tenant B's raw compressed stream must match a brand-new writer byte for byte,
				// proving no bufio, dictionary, hash-table, header, or CRC state leaked from tenant A.
				wantB := freshGzipBytes(t, level, func(zw io.Writer) {
					for range linesB {
						_, err := zw.Write(lineB)
						require.NoError(t, err)
					}
				})
				assert.Equal(t, wantB, bufB.Bytes(), "level %d", level)

				zr, err := gzip.NewReader(&bufB)
				require.NoError(t, err)
				plainB, err := io.ReadAll(zr)
				require.NoError(t, err)
				require.NoError(t, zr.Close())
				assert.Equal(t, tenantB, plainB, "level %d", level)
				assert.NotContains(t, string(plainB), secretA, "level %d", level)
			}
		})
	}
}

func TestPooledGzipWriterCloseNoopAfterRelease(t *testing.T) {
	for _, level := range []int{gzip.BestSpeed, gzip.StatelessCompression} {
		t.Run(fmt.Sprintf("level=%d", level), func(t *testing.T) {
			var buf bytes.Buffer
			w := &pooledGzipWriter{level: level, buf: &buf}
			require.NoError(t, w.Close())
			_, err := w.Write([]byte("hello"))
			require.NoError(t, err)
			require.NoError(t, w.Close())
			w.release()
			require.NoError(t, w.Close())
		})
	}
}
