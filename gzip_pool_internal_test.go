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
	"io"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPooledGzipWriterLevelIsolation checks that after the pools are warmed
// with writers of every level, a pooled writer at each level produces exactly
// the bytes of a fresh writer at that level.
func TestPooledGzipWriterLevelIsolation(t *testing.T) {
	payload := bytes.Repeat([]byte(`{"message":"hello pooled gzip","n":12345}`+"\n"), 2000)
	levels := []int{gzip.StatelessCompression, gzip.HuffmanOnly, gzip.DefaultCompression, gzip.BestSpeed, 2, 3, 4, 5, 6, 7, 8, gzip.BestCompression, gzip.UltraCompression}

	compress := func(level int) []byte {
		var buf bytes.Buffer
		w := &pooledGzipWriter{level: level, buf: &buf}
		_, err := w.Write(payload)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		out := bytes.Clone(buf.Bytes())
		w.release()
		return out
	}
	fresh := func(level int) []byte {
		var buf bytes.Buffer
		zw, err := gzip.NewWriterLevel(&buf, level)
		require.NoError(t, err)
		_, _ = zw.Write(payload)
		require.NoError(t, zw.Close())
		return buf.Bytes()
	}

	for round := 0; round < 3; round++ {
		for _, level := range levels {
			assert.Equal(t, fresh(level), compress(level), "round %d level %d", round, level)
		}
	}
}

func TestPooledGzipWriterReleaseDetachesBuffer(t *testing.T) {
	var a, b bytes.Buffer
	zw, err := getGzipWriter(gzip.BestSpeed, &a)
	require.NoError(t, err)
	_, _ = zw.Write([]byte("tenant a, never flushed"))
	putGzipWriter(gzip.BestSpeed, zw)
	aLen := a.Len()

	// Whoever checks the writer out next writes into its own buffer only.
	zw2, err := getGzipWriter(gzip.BestSpeed, &b)
	require.NoError(t, err)
	_, _ = zw2.Write([]byte("tenant b"))
	require.NoError(t, zw2.Close())
	assert.Equal(t, aLen, a.Len(), "released writer must not write to the old buffer")

	zr, err := gzip.NewReader(&b)
	require.NoError(t, err)
	got, err := io.ReadAll(zr)
	require.NoError(t, err)
	assert.Equal(t, "tenant b", string(got))
}

func TestPooledGzipWriterOutOfRangeLevel(t *testing.T) {
	var buf bytes.Buffer
	w := &pooledGzipWriter{level: 42, buf: &buf}
	_, err := w.Write([]byte("x"))
	require.Error(t, err)
	w.release() // must not panic
}

type failingWriter struct{ after int }

func (f *failingWriter) Write(p []byte) (int, error) {
	if f.after -= len(p); f.after < 0 {
		return 0, errors.New("disk full")
	}
	return len(p), nil
}

// A writer that hit a write error is safe to pool: Reset clears the sticky
// error and the compressor state, so the next checkout matches a fresh writer.
func TestPooledGzipWriterReusableAfterWriteError(t *testing.T) {
	payload := bytes.Repeat([]byte("pooled writers recover after errors\n"), 50_000)
	for _, level := range []int{gzip.BestSpeed, gzip.DefaultCompression, gzip.BestCompression} {
		zw, err := getGzipWriter(level, &failingWriter{after: 100})
		require.NoError(t, err)
		_, werr := zw.Write(payload)
		if werr == nil {
			werr = zw.Close()
		}
		require.Error(t, werr, "level %d", level)
		putGzipWriter(level, zw)

		var got, want bytes.Buffer
		zw, err = getGzipWriter(level, &got)
		require.NoError(t, err)
		_, err = zw.Write(payload)
		require.NoError(t, err)
		require.NoError(t, zw.Close())

		fresh, err := gzip.NewWriterLevel(&want, level)
		require.NoError(t, err)
		_, _ = fresh.Write(payload)
		require.NoError(t, fresh.Close())
		assert.Equal(t, want.Bytes(), got.Bytes(), "level %d", level)
		putGzipWriter(level, zw)
	}
}

// TestPooledGzipWriterCrossTenantNoLeak verifies that reusing the exact same
// *gzip.Writer across two tenants produces byte-for-byte identical compressed
// output to a fresh writer, even when tenant B shares substrings with tenant A
// and even when tenant A never closed its writer before release.
func TestPooledGzipWriterCrossTenantNoLeak(t *testing.T) {
	const shared = "shared-log-prefix-service-checkout-prod-us-east-1 "
	const secretA = "TENANT_A_SECRET_TOKEN_9f86d081884c7d659a2feaa0c55ad015"
	// Exceed the 32 KiB deflate window so both history and hash tables are populated.
	tenantA := []byte(strings.Repeat(shared+secretA+"\n", 1024))
	tenantB := []byte(strings.Repeat(shared+"tenant-b-public-event-payload\n", 128))

	// Pin the goroutine and pause GC so sync.Pool returns the exact writer.
	// Under -race, sync.Pool intentionally drops 25% of Put calls, so retry
	// until the pool hands back the same *gzip.Writer pointer.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	for level := gzipMinLevel; level <= gzipMaxLevel; level++ {
		for _, closeBeforeRelease := range []bool{true, false} {
			var bufA, bufB, wantB bytes.Buffer
			var zwA, zwB *gzip.Writer
			var lenA int
			for range 64 {
				bufA.Reset()
				var err error
				zwA, err = getGzipWriter(level, &bufA)
				require.NoError(t, err)
				_, err = zwA.Write(tenantA)
				require.NoError(t, err)
				if closeBeforeRelease {
					require.NoError(t, zwA.Close())
				}
				lenA = bufA.Len()
				putGzipWriter(level, zwA)

				zwB, err = getGzipWriter(level, &bufB)
				require.NoError(t, err)
				if zwB == zwA {
					break
				}
			}
			require.Same(t, zwA, zwB, "level %d closed=%v: expected pool to return same writer", level, closeBeforeRelease)

			_, err := zwB.Write(tenantB)
			require.NoError(t, err)
			require.NoError(t, zwB.Close())
			putGzipWriter(level, zwB)

			// Tenant A's buffer must not be modified after release.
			assert.Equal(t, lenA, bufA.Len(), "level %d closed=%v", level, closeBeforeRelease)

			// Tenant B's raw compressed stream must match a brand-new writer byte for byte,
			// proving no dictionary, hash-table, header, or CRC state leaked from tenant A.
			fresh, err := gzip.NewWriterLevel(&wantB, level)
			require.NoError(t, err)
			_, err = fresh.Write(tenantB)
			require.NoError(t, err)
			require.NoError(t, fresh.Close())
			assert.Equal(t, wantB.Bytes(), bufB.Bytes(), "level %d closed=%v", level, closeBeforeRelease)

			zr, err := gzip.NewReader(&bufB)
			require.NoError(t, err)
			plainB, err := io.ReadAll(zr)
			require.NoError(t, err)
			require.NoError(t, zr.Close())
			assert.Equal(t, tenantB, plainB, "level %d closed=%v", level, closeBeforeRelease)
			assert.NotContains(t, string(plainB), secretA, "level %d closed=%v", level, closeBeforeRelease)
		}
	}
}
