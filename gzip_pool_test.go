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

package docappender_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elastic/go-docappender/v2"
	"github.com/elastic/go-docappender/v2/docappendertest"
)

// tenantRecorder is a mock Elasticsearch handler that records, per request,
// the tenants found in the (decompressed) bulk body, and optionally fails
// the first request it sees for a given tenant.
type tenantRecorder struct {
	mu       sync.Mutex
	requests [][]string // tenants per request, one entry per document
	failOnce map[string]bool
}

func (r *tenantRecorder) handle(w http.ResponseWriter, req *http.Request) {
	docs, result := docappendertest.DecodeBulkRequest(req)
	tenants := make([]string, 0, len(docs))
	for _, d := range docs {
		var doc struct{ Tenant string }
		_ = json.Unmarshal(d, &doc)
		tenants = append(tenants, doc.Tenant)
	}
	r.mu.Lock()
	r.requests = append(r.requests, tenants)
	fail := len(tenants) > 0 && r.failOnce[tenants[0]]
	if fail {
		delete(r.failOnce, tenants[0])
	}
	r.mu.Unlock()
	if fail {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(result)
}

// assertSingleTenantRequests checks that every request only carries the
// documents of one tenant, and returns the number of documents seen per tenant.
func (r *tenantRecorder) assertSingleTenantRequests(t *testing.T) map[string]int {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := map[string]int{}
	for i, tenants := range r.requests {
		for _, tenant := range tenants {
			assert.Equal(t, tenants[0], tenant, "request %d mixes tenants", i)
			counts[tenant]++
		}
	}
	return counts
}

func addTenantDocs(t testing.TB, bi *docappender.BulkIndexer, tenant string, n int) {
	for i := 0; i < n; i++ {
		require.NoError(t, bi.Add(docappender.BulkIndexerItem{
			Index: "logs-" + tenant,
			Body:  newJSONReader(map[string]any{"tenant": tenant, "n": i}),
		}))
	}
}

func TestBulkIndexerGzipPoolAlternatingTenantsAfterFailedFlush(t *testing.T) {
	rec := &tenantRecorder{failOnce: map[string]bool{"a": true}}
	client := docappendertest.NewMockElasticsearchClient(t, rec.handle)
	cfg := docappender.BulkIndexerConfig{Client: client, CompressionLevel: gzip.BestSpeed}
	newSession := func() *docappender.BulkIndexer {
		bi, err := docappender.NewBulkIndexer(cfg)
		require.NoError(t, err)
		return bi
	}

	// Sessions for A and B are open at the same time, so each holds its
	// own writer; A's flush fails and returns its writer to the pool.
	a, b := newSession(), newSession()
	addTenantDocs(t, a, "a", 20)
	addTenantDocs(t, b, "b", 30)

	_, err := a.Flush(t.Context())
	require.Error(t, err)
	assert.Zero(t, a.Items(), "failed flush must drop the session's documents")
	assert.Zero(t, a.Len(), "failed flush must drop the compressed body")

	stat, err := b.Flush(t.Context())
	require.NoError(t, err)
	assert.Equal(t, int64(30), stat.Indexed)

	// New sessions alternate tenants and get recycled writers.
	for i := 0; i < 10; i++ {
		tenant := []string{"a", "b"}[i%2]
		s := newSession()
		addTenantDocs(t, s, tenant, 5)
		stat, err := s.Flush(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int64(5), stat.Indexed)
	}

	counts := rec.assertSingleTenantRequests(t)
	assert.Equal(t, map[string]int{"a": 20 + 25, "b": 30 + 25}, counts)
}

func TestBulkIndexerGzipPoolReusedIndexerAfterFlush(t *testing.T) {
	rec := &tenantRecorder{}
	client := docappendertest.NewMockElasticsearchClient(t, rec.handle)
	bi, err := docappender.NewBulkIndexer(docappender.BulkIndexerConfig{Client: client, CompressionLevel: gzip.BestSpeed})
	require.NoError(t, err)

	// One indexer flushed repeatedly must lazily check a writer out again.
	for _, tenant := range []string{"a", "b", "a"} {
		addTenantDocs(t, bi, tenant, 3)
		_, err := bi.Flush(t.Context())
		require.NoError(t, err)
	}
	assert.Equal(t, map[string]int{"a": 6, "b": 3}, rec.assertSingleTenantRequests(t))
}

func TestBulkIndexerGzipPoolConcurrentSessions(t *testing.T) {
	rec := &tenantRecorder{}
	client := docappendertest.NewMockElasticsearchClient(t, rec.handle)

	const goroutines, sessions, docs = 16, 20, 7
	var wg sync.WaitGroup
	var failures atomic.Int64
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tenant := fmt.Sprintf("t%d", g)
			level := []int{gzip.BestSpeed, gzip.DefaultCompression, gzip.BestCompression}[g%3]
			for i := 0; i < sessions; i++ {
				bi, err := docappender.NewBulkIndexer(docappender.BulkIndexerConfig{Client: client, CompressionLevel: level})
				if err != nil {
					failures.Add(1)
					return
				}
				addTenantDocs(t, bi, tenant, docs)
				if stat, err := bi.Flush(t.Context()); err != nil || stat.Indexed != docs {
					failures.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	require.Zero(t, failures.Load())

	counts := rec.assertSingleTenantRequests(t)
	require.Len(t, counts, goroutines)
	for tenant, n := range counts {
		assert.Equal(t, sessions*docs, n, tenant)
	}
}

// A flush that queues document retries releases the pooled writer, and
// writing the retried documents checks one out again. Another session can use
// that writer in between, so the retried documents must still be
// compressed into the retrying indexer's own buffer.
func TestBulkIndexerGzipPoolDocumentRetryWithInterleavedSession(t *testing.T) {
	const ok, tooMany = http.StatusCreated, http.StatusTooManyRequests
	for _, level := range []int{gzip.BestSpeed, gzip.DefaultCompression, gzip.BestCompression} {
		t.Run(fmt.Sprintf("level=%d", level), func(t *testing.T) {
			const rounds = 5
			var replies []http.HandlerFunc
			for range rounds {
				replies = append(replies,
					documentStatuses(t, []string{"a1", "a2", "a3", "a4"}, ok, tooMany, ok, tooMany),
					documentStatuses(t, []string{"b1", "b2"}, ok, ok),
					documentStatuses(t, []string{"a2", "a4"}, ok, tooMany),
					documentStatuses(t, []string{"a4"}, ok),
				)
			}
			cfg := bulkReplies(t, replies...)
			cfg.CompressionLevel = level
			cfg.MaxDocumentRetries = 3
			cfg.PopulateFailedDocsInput = true

			newSession := func() *docappender.BulkIndexer {
				bi, err := docappender.NewBulkIndexer(cfg)
				require.NoError(t, err)
				return bi
			}
			for range rounds {
				a := newSession()
				addDocuments(t, a, "a1", "a2", "a3", "a4")
				stat := flushNoError(t, a)
				assert.EqualValues(t, 2, stat.Indexed)
				assert.EqualValues(t, 2, stat.RetriedDocs)
				require.Equal(t, 2, a.Items())

				// The interleaved session takes the writer a released.
				b := newSession()
				addDocuments(t, b, "b1", "b2")
				stat = flushNoError(t, b)
				assert.EqualValues(t, 2, stat.Indexed)

				stat = flushNoError(t, a)
				assert.EqualValues(t, 1, stat.Indexed)
				assert.EqualValues(t, 1, stat.RetriedDocs)
				assert.EqualValues(t, 2, stat.GreatestRetry)
				require.Equal(t, 1, a.Items())

				stat = flushNoError(t, a)
				assert.EqualValues(t, 1, stat.Indexed)
				assert.Zero(t, a.Items())
			}
		})
	}
}

// BulkIndexerPool creates indexers without validating the config, so levels
// outside the range accepted by Validate must still work, pooled or not.
func TestBulkIndexerPoolGzipLevelsOutsideValidatedRange(t *testing.T) {
	for _, level := range []int{gzip.StatelessCompression, gzip.HuffmanOnly, gzip.UltraCompression} {
		t.Run(fmt.Sprintf("level=%d", level), func(t *testing.T) {
			rec := &tenantRecorder{}
			client := docappendertest.NewMockElasticsearchClient(t, rec.handle)
			pool := docappender.NewBulkIndexerPool(1, 1, 1, docappender.BulkIndexerConfig{
				Client: client, CompressionLevel: level,
			})
			pool.Register("id")
			for i := 0; i < 3; i++ {
				bi, err := pool.Get(t.Context(), "id")
				require.NoError(t, err)
				addTenantDocs(t, bi, "a", 5)
				stat, err := bi.Flush(t.Context())
				require.NoError(t, err)
				assert.EqualValues(t, 5, stat.Indexed)
				pool.Put("id", bi)
			}
			assert.Equal(t, map[string]int{"a": 15}, rec.assertSingleTenantRequests(t))
		})
	}
}
