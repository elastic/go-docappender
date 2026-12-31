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
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.elastic.co/fastjson"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/elastic/go-docappender/v2"
	"github.com/elastic/go-docappender/v2/docappendertest"
)

func TestAppenderWithFailureStore(t *testing.T) {
	var bytesTotal int64
	var bytesUncompressed int64
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		require.Len(t, r.URL.Query(), 1)
		require.Equal(t, strings.Join([]string{
			"items.*._index",
			"items.*.status",
			"items.*.failure_store",
			"items.*.error.type",
			"items.*.error.reason",
		}, ","), r.URL.Query().Get("filter_path"))
		bytesTotal += r.ContentLength
		_, result, stat := docappendertest.DecodeBulkRequestWithStats(r)
		bytesUncompressed += stat.UncompressedBytes
		result.HasErrors = true
		// Respond with an error for the first two items, with one indicating
		// "too many requests". These will be recorded as failures in indexing
		// stats.
		for i := range result.Items {
			if i > 5 {
				break
			}
			for action, item := range result.Items[i] {
				switch i {
				case 0:
					item.Status = http.StatusInternalServerError
				case 1:
					item.Status = http.StatusTooManyRequests
				case 2:
					item.Status = http.StatusUnauthorized
				case 3:
					item.FailureStore = string(docappender.FailureStoreStatusUsed)
				case 4:
					item.FailureStore = string(docappender.FailureStoreStatusFailed)
				case 5:
					item.FailureStore = string(docappender.FailureStoreStatusNotEnabled)
				}
				result.Items[i][action] = item
			}
		}
		json.NewEncoder(w).Encode(result)
	})

	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.CumulativeTemporality
		},
	))

	indexerAttrs := attribute.NewSet(
		attribute.String("a", "b"), attribute.String("c", "d"),
	)

	indexer, err := docappender.New(client, docappender.Config{
		FlushInterval:    time.Minute,
		MeterProvider:    sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		MetricAttributes: indexerAttrs,
	})

	require.NoError(t, err)
	defer indexer.Close(context.Background())

	const N = 10
	for i := 0; i < N; i++ {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}

	// Collect metrics before flushing.
	var rm metricdata.ResourceMetrics
	require.NoError(t, rdr.Collect(context.Background(), &rm))

	availableBulkIndexers := int64(10) // default is 10
	assert.Eventually(t, func() bool {
		for _, m := range rm.ScopeMetrics[0].Metrics {
			assert.NoError(t, rdr.Collect(context.Background(), &rm))
			if m.Name == "elasticsearch.bulk_requests.available" {
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					if dp.Value < availableBulkIndexers {
						return true
					}
				}
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond)

	// Appender has not been flushed, there is one active bulk indexer.
	var asserted atomic.Int64
	assertCounter := docappendertest.NewAssertCounter(t, &asserted)

	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch m.Name {
		case "elasticsearch.events.count":
			assertCounter(m, N, indexerAttrs)
		case "elasticsearch.events.queued":
			assertCounter(m, N, indexerAttrs)
		case "elasticsearch.bulk_requests.available":
			assertCounter(m, 9, indexerAttrs)
		case "elasticsearch.bulk_requests.inflight":
			assertCounter(m, 1, indexerAttrs)
		}
	})
	assert.Equal(t, int64(4), asserted.Load())

	// Closing the indexer flushes enqueued documents.
	err = indexer.Close(context.Background())
	require.NoError(t, err)

	// Collect metrics after flushing.
	assert.NoError(t, rdr.Collect(context.Background(), &rm))
	asserted.Store(0)
	assertCounter = docappendertest.NewAssertCounter(t, &asserted)

	var processedAsserted int
	assertProcessedCounter := func(metric metricdata.Metrics, attrs attribute.Set) {
		asserted.Add(1)
		counter := metric.Data.(metricdata.Sum[int64])
		for _, dp := range counter.DataPoints {
			metricdatatest.AssertHasAttributes(t, dp, attrs.ToSlice()...)
			status, exist := dp.Attributes.Value(attribute.Key("status"))
			assert.True(t, exist)
			switch status.AsString() {
			case "Success":
				processedAsserted++
				assert.Equal(t, int64(N-3), dp.Value)
			case "FailedClient":
				processedAsserted++
				assert.Equal(t, int64(1), dp.Value)
			case "FailedServer":
				processedAsserted++
				assert.Equal(t, int64(1), dp.Value)
			case "TooMany":
				processedAsserted++
				assert.Equal(t, int64(1), dp.Value)
			case "FailureStore":
				processedAsserted++
				fs, exist := dp.Attributes.Value(attribute.Key("failure_store"))
				assert.True(t, exist)
				assert.Contains(
					t,
					[]docappender.FailureStoreStatus{
						docappender.FailureStoreStatusUsed,
						docappender.FailureStoreStatusFailed,
						docappender.FailureStoreStatusNotEnabled,
					},
					docappender.FailureStoreStatus(fs.AsString()),
				)
			default:
				assert.FailNow(t, "Unexpected metric with status: "+status.AsString())
			}
		}
	}

	// Check the set of names and then check the counter or histogram.
	unexpectedMetrics := []string{}
	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch m.Name {
		case "elasticsearch.events.count":
			assertCounter(m, N, indexerAttrs)
		case "elasticsearch.events.queued":
			assertCounter(m, 0, indexerAttrs)
		case "elasticsearch.bulk_requests.count":
			assertCounter(m, 1, indexerAttrs)
		case "elasticsearch.events.processed":
			assertProcessedCounter(m, indexerAttrs)
		case "elasticsearch.bulk_requests.available":
			assertCounter(m, 0, indexerAttrs)
		case "elasticsearch.indexer.created":
			assertCounter(m, 1, indexerAttrs)
		case "elasticsearch.indexer.destroyed":
			assertCounter(m, 1, indexerAttrs)
		case "elasticsearch.flushed.bytes":
			assertCounter(m, bytesTotal, indexerAttrs)
		case "elasticsearch.flushed.uncompressed.bytes":
			assertCounter(m, bytesUncompressed, indexerAttrs)
		case "elasticsearch.buffer.latency", "elasticsearch.flushed.latency":
			// expect this metric name but no assertions done
			// as it's histogram and it's checked elsewhere
		case "elasticsearch.bulk_requests.inflight":
			// Concurrent bulk requests are observed, but ignored.
		default:
			unexpectedMetrics = append(unexpectedMetrics, m.Name)
		}
	})

	assert.Empty(t, unexpectedMetrics)
	assert.Equal(t, int64(7), asserted.Load())
	assert.Equal(t, 7, processedAsserted)
}

func TestAppenderRetryTooMany(t *testing.T) {
	var bytesTotal int64
	var bytesUncompressed int64
	var first atomic.Bool
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		bytesTotal += r.ContentLength
		_, result, stat := docappendertest.DecodeBulkRequestWithStats(r)
		bytesUncompressed += stat.UncompressedBytes
		if first.CompareAndSwap(false, true) {
			result.HasErrors = true
			// Respond with an error for the first two items, with one indicating
			// "too many requests". These will be recorded as failures in indexing
			// stats.
			for i := range result.Items {
				if i > 2 {
					break
				}
				status := http.StatusInternalServerError
				switch i {
				case 1:
					status = http.StatusTooManyRequests
				case 2:
					status = http.StatusUnauthorized
				}
				for action, item := range result.Items[i] {
					item.Status = status
					result.Items[i][action] = item
				}
			}
		}
		json.NewEncoder(w).Encode(result)
	})

	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.CumulativeTemporality
		},
	))

	indexerAttrs := attribute.NewSet(
		attribute.String("a", "b"), attribute.String("c", "d"),
	)

	indexer, err := docappender.New(client, docappender.Config{
		FlushInterval:      time.Minute,
		FlushBytes:         800, // this is enough to flush after 9 documents
		MaxRequests:        1,   // to ensure the test is stable
		MaxDocumentRetries: 1,   // to test the document retry logic
		MeterProvider:      sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		MetricAttributes:   indexerAttrs,
	})

	require.NoError(t, err)
	defer indexer.Close(context.Background())

	const N = 10
	for i := 0; i < N; i++ {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}

	var rm metricdata.ResourceMetrics
	assert.NoError(t, rdr.Collect(context.Background(), &rm))

	var asserted atomic.Int64
	assertCounter := docappendertest.NewAssertCounter(t, &asserted)

	assert.Eventually(t, func() bool {
		for _, m := range rm.ScopeMetrics[0].Metrics {
			assert.NoError(t, rdr.Collect(context.Background(), &rm))
			if m.Name == "elasticsearch.bulk_requests.count" {
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					if dp.Value == int64(1) {
						return true
					}
				}
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond)

	// Check the set of names and then check the counter or histogram.
	var processedAsserted int
	unexpectedMetrics := []string{}
	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch m.Name {
		case "elasticsearch.events.count":
			assertCounter(m, int64(N), indexerAttrs)
		case "elasticsearch.events.queued":
			assertCounter(m, int64(1), indexerAttrs)
		case "elasticsearch.bulk_requests.count":
			assertCounter(m, int64(1), indexerAttrs)
		case "elasticsearch.events.processed":
			asserted.Add(1)
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				metricdatatest.AssertHasAttributes(t, dp, indexerAttrs.ToSlice()...)
				status, exist := dp.Attributes.Value(attribute.Key("status"))
				assert.True(t, exist)
				switch status.AsString() {
				case "Success":
					processedAsserted++
					assert.Equal(t, int64(7), dp.Value)
				case "FailedClient":
					processedAsserted++
					assert.Equal(t, int64(1), dp.Value)
				case "FailedServer":
					processedAsserted++
					assert.Equal(t, int64(1), dp.Value)
				case "TooMany":
					processedAsserted++
					assert.Equal(t, int64(1), dp.Value)
				case "FailureStore":
					processedAsserted++
					fs, exist := dp.Attributes.Value(attribute.Key("failure_store"))
					assert.True(t, exist)
					assert.Contains(
						t,
						[]docappender.FailureStoreStatus{
							docappender.FailureStoreStatusUsed,
							docappender.FailureStoreStatusFailed,
							docappender.FailureStoreStatusNotEnabled,
						},
						docappender.FailureStoreStatus(fs.AsString()),
					)
				default:
					assert.FailNow(t, "Unexpected metric with status: "+status.AsString())
				}
			}
		case "elasticsearch.events.retried":
			assertCounter(m, 1, attribute.NewSet(
				attribute.String("a", "b"),
				attribute.String("c", "d"),
				attribute.Int("greatest_retry", 1),
			))
		case "elasticsearch.bulk_requests.available":
			assertCounter(m, int64(1), indexerAttrs)
		case "elasticsearch.flushed.bytes":
			assertCounter(m, bytesTotal, indexerAttrs)
		case "elasticsearch.flushed.uncompressed.bytes":
			assertCounter(m, bytesUncompressed, indexerAttrs)
		case "elasticsearch.buffer.latency", "elasticsearch.flushed.latency":
			// expect this metric name but no assertions done
			// as it's histogram and it's checked elsewhere
		case "elasticsearch.bulk_requests.inflight":
			// Concurrent bulk requests are observed, but ignored.
		default:
			unexpectedMetrics = append(unexpectedMetrics, m.Name)
		}
	})

	assert.Empty(t, unexpectedMetrics)
	assert.Equal(t, int64(8), asserted.Load())
	assert.Equal(t, 3, processedAsserted)

	// Closing the indexer flushes enqueued documents.
	err = indexer.Close(context.Background())
	require.NoError(t, err)

	// Collect metrics before flushing.
	assert.NoError(t, rdr.Collect(context.Background(), &rm))

	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch m.Name {
		case "elasticsearch.events.count":
			assertCounter(m, int64(N), indexerAttrs)
		case "elasticsearch.events.queued":
			assertCounter(m, int64(0), indexerAttrs)
		case "elasticsearch.events.processed":
			asserted.Add(1)
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				metricdatatest.AssertHasAttributes(t, dp, indexerAttrs.ToSlice()...)
				status, exist := dp.Attributes.Value(attribute.Key("status"))
				assert.True(t, exist)
				switch status.AsString() {
				case "Success":
					assert.Equal(t, int64(8), dp.Value)
				case "FailedClient":
					assert.Equal(t, int64(1), dp.Value)
				case "FailedServer":
					assert.Equal(t, int64(1), dp.Value)
				case "TooMany":
					assert.Equal(t, int64(1), dp.Value)
				case "FailureStore":
					fs, exist := dp.Attributes.Value(attribute.Key("failure_store"))
					assert.True(t, exist)
					assert.Contains(
						t,
						[]docappender.FailureStoreStatus{
							docappender.FailureStoreStatusUsed,
							docappender.FailureStoreStatusFailed,
							docappender.FailureStoreStatusNotEnabled,
						},
						docappender.FailureStoreStatus(fs.AsString()),
					)
				default:
					assert.FailNow(t, "Unexpected metric with status: "+status.AsString())
				}
			}
		case "elasticsearch.bulk_requests.available":
			assertCounter(m, int64(0), indexerAttrs)
		case "elasticsearch.flushed.bytes":
			assertCounter(m, bytesTotal, indexerAttrs)
		case "elasticsearch.flushed.uncompressed.bytes":
			assertCounter(m, bytesUncompressed, indexerAttrs)
		}
	})
}

func TestAppenderAvailableAppenders(t *testing.T) {
	unblockRequests := make(chan struct{})
	receivedFlush := make(chan struct{})
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		receivedFlush <- struct{}{}
		// Wait until signaled to service requests
		<-unblockRequests
		_, result := docappendertest.DecodeBulkRequest(r)
		json.NewEncoder(w).Encode(result)
	})

	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.DeltaTemporality
		},
	))

	indexer, err := docappender.New(client, docappender.Config{
		MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		FlushInterval: time.Minute,
		FlushBytes:    1,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	const N = 10
	for i := 0; i < N; i++ {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}
	timeout := time.NewTimer(2 * time.Second)
	defer timeout.Stop()
	for i := 0; i < N; i++ {
		select {
		case <-receivedFlush:
		case <-timeout.C:
			t.Fatalf("timed out waiting for %d, received %d", N, i)
		}
	}

	var rm metricdata.ResourceMetrics
	assert.NoError(t, rdr.Collect(context.Background(), &rm))

	// FlushBytes is set arbitrarily low, forcing a flush on each new
	// document. There should be no available bulk indexers.
	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch m.Name {
		case "elasticsearch.events.count":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(N), dp.Value)
			}
		case "elasticsearch.events.queued":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(N), dp.Value)
			}
		case "elasticsearch.bulk_requests.inflight":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(N), dp.Value)
			}
		case "elasticsearch.bulk_requests.count":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(N), dp.Value)
			}
		case "elasticsearch.bulk_requests.available":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(0), dp.Value)
			}
		}
	})

	close(unblockRequests)
	err = indexer.Close(context.Background())
	require.NoError(t, err)

	assert.NoError(t, rdr.Collect(context.Background(), &rm))
	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch m.Name {
		case "elasticsearch.events.count":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(N), dp.Value)
			}
		case "elasticsearch.bulk_requests.count":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(N), dp.Value)
			}
		case "elasticsearch.events.processed":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(N), dp.Value)
			}
		case "elasticsearch.bulk_requests.available":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(0), dp.Value)
			}
		}
	})
}

func TestAppenderEncoding(t *testing.T) {
	var indexed [][]byte
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		var result docappendertest.BulkIndexerResponse
		indexed, result = docappendertest.DecodeBulkRequest(r)
		json.NewEncoder(w).Encode(result)
	})
	indexer, err := docappender.New(client, docappender.Config{
		FlushInterval: time.Minute,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	err = indexer.Add(context.Background(), "logs-foo-testing", newJSONReader(map[string]any{
		"@timestamp":            time.Unix(123, 456789111).UTC().Format(docappendertest.TimestampFormat),
		"data_stream.type":      "logs",
		"data_stream.dataset":   "foo",
		"data_stream.namespace": "testing",
	}))
	require.NoError(t, err)

	// Closing the indexer flushes enqueued documents.
	err = indexer.Close(context.Background())
	require.NoError(t, err)

	require.Len(t, indexed, 1)
	var decoded map[string]interface{}
	err = json.Unmarshal(indexed[0], &decoded)
	require.NoError(t, err)
	assert.Equal(t, map[string]interface{}{
		"@timestamp":            "1970-01-01T00:02:03.456Z",
		"data_stream.type":      "logs",
		"data_stream.dataset":   "foo",
		"data_stream.namespace": "testing",
	}, decoded)
}

func TestAppenderCompressionLevel(t *testing.T) {
	var bytesTotal int64
	var bytesUncompressedTotal int64
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		bytesTotal += r.ContentLength
		_, result, stat := docappendertest.DecodeBulkRequestWithStats(r)
		bytesUncompressedTotal += stat.UncompressedBytes
		json.NewEncoder(w).Encode(result)
	})

	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.DeltaTemporality
		},
	))

	indexer, err := docappender.New(client, docappender.Config{
		CompressionLevel: gzip.BestSpeed,
		FlushInterval:    time.Minute,
		MeterProvider:    sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	addMinimalDoc(t, indexer, "logs-foo-testing")

	// Closing the indexer flushes enqueued documents.
	err = indexer.Close(context.Background())
	require.NoError(t, err)

	var rm metricdata.ResourceMetrics
	assert.NoError(t, rdr.Collect(context.Background(), &rm))
	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch m.Name {
		case "elasticsearch.events.count":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(1), dp.Value)
			}
		case "elasticsearch.events.queued":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(0), dp.Value)
			}
		case "elasticsearch.bulk_requests.count":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(1), dp.Value)
			}
		case "elasticsearch.bulk_requests.available":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(0), dp.Value)
			}
		case "elasticsearch.flushed.bytes":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(bytesTotal), dp.Value)
			}
		case "elasticsearch.flushed.uncompressed.bytes":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(bytesUncompressedTotal), dp.Value)
			}
		}
	})
}

func TestAppenderFlushInterval(t *testing.T) {
	requests := make(chan struct{}, 1)
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case requests <- struct{}{}:
		}
	})
	indexer, err := docappender.New(client, docappender.Config{
		// Default flush bytes is 5MB
		FlushInterval: time.Millisecond,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	select {
	case <-requests:
		t.Fatal("unexpected request, no documents buffered")
	case <-time.After(50 * time.Millisecond):
	}

	addMinimalDoc(t, indexer, "logs-foo-testing")

	select {
	case <-requests:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for request, flush interval elapsed")
	}
}

func TestAppenderFlushTimeout(t *testing.T) {
	done := make(chan struct{}, 1)
	defer close(done)

	client := docappendertest.NewMockElasticsearchClient(t, func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-done:
		}
	})
	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.DeltaTemporality
		},
	))
	indexer, err := docappender.New(client, docappender.Config{
		// Default flush bytes is 5MB
		FlushBytes:    1,
		FlushTimeout:  50 * time.Millisecond,
		MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	addMinimalDoc(t, indexer, "logs-foo-testing")

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	indexer.Close(ctx)

	var rm metricdata.ResourceMetrics
	assert.NoError(t, rdr.Collect(context.Background(), &rm))

	var asserted atomic.Int64
	assertCounter := docappendertest.NewAssertCounter(t, &asserted)
	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch m.Name {
		case "elasticsearch.events.processed":
			assertCounter(m, 1, attribute.NewSet(attribute.String("status", "Timeout")))
		}
	})
	assert.Equal(t, int64(1), asserted.Load())
}

func TestAppenderFlushMetric(t *testing.T) {
	requests := make(chan docappendertest.BulkIndexerResponse)
	client := docappendertest.NewMockElasticsearchClient(t, func(_ http.ResponseWriter, r *http.Request) {
		_, items := docappendertest.DecodeBulkRequest(r)
		select {
		case <-r.Context().Done():
		case requests <- items:
		}
	})

	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.DeltaTemporality
		},
	))

	indexerAttrs := attribute.NewSet(
		attribute.String("a", "b"), attribute.String("c", "d"),
	)
	indexer, err := docappender.New(client, docappender.Config{
		FlushBytes:       1,
		MeterProvider:    sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		MetricAttributes: indexerAttrs,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	select {
	case <-requests:
		t.Fatal("unexpected request, no documents buffered")
	case <-time.After(50 * time.Millisecond):
	}

	docs := 12
	for i := 0; i < docs; i++ {
		addMinimalDoc(t, indexer, fmt.Sprintf("logs-foo-testing-%d", i))
	}

	timeout := time.After(time.Second)
	for i := 0; i < docs; i++ {
		select {
		case res := <-requests:
			assert.Len(t, res.Items, 1)
		case <-timeout:
			t.Fatal("timed out waiting for request, flush interval elapsed")
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	var rm metricdata.ResourceMetrics
	assert.NoError(t, rdr.Collect(ctx, &rm))

	var asserted int
	assertHistogram := func(latencyMetric metricdata.Metrics, count int, ignoreCount bool, attrs attribute.Set) {
		asserted++
		assert.Equal(t, "s", latencyMetric.Unit)
		histo := latencyMetric.Data.(metricdata.Histogram[float64])
		for _, dp := range histo.DataPoints {
			if !ignoreCount {
				assert.Equal(t, count, int(dp.Count))
			} else {
				assert.GreaterOrEqual(t, int(dp.Count), count)
			}
			assert.Positive(t, dp.Sum)
			assert.Equal(t, attrs, dp.Attributes)
		}
	}
	for _, metric := range rm.ScopeMetrics[0].Metrics {
		switch metric.Name {
		case "elasticsearch.buffer.latency":
			assertHistogram(metric, docs, false, indexerAttrs)
		case "elasticsearch.flushed.latency":
			assertHistogram(metric, 2, true, indexerAttrs)
		}
	}
	assert.Equal(t, 2, asserted)
}

func TestAppenderFlushBytes(t *testing.T) {
	requests := make(chan struct{}, 1)
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case requests <- struct{}{}:
		default:
		}
	})
	indexer, err := docappender.New(client, docappender.Config{
		FlushBytes: 1024,
		// Default flush interval is 30 seconds
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	addMinimalDoc(t, indexer, "logs-foo-testing")

	select {
	case <-requests:
		t.Fatal("unexpected request, flush bytes not exceeded")
	case <-time.After(50 * time.Millisecond):
	}

	for i := 0; i < 100; i++ {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}

	select {
	case <-requests:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for request, flush bytes exceeded")
	}
}

func TestAppenderFlushRequestError(t *testing.T) {
	originalError := []byte(`{"error": {"root_cause": [{"type": "x_content_parse_exception","reason": "reason"}],"type": "x_content_parse_exception","reason": "reason","caused_by": {"type": "json_parse_exception","reason": "reason"}},"status": 400}`)
	reducedError := []byte(`{"error":{"type":"x_content_parse_exception","caused_by":{"type":"json_parse_exception"}}}`)

	// This test ensures that the appender correctly categorizes and quantifies
	// failed requests with different failure scenarios. Since a bulk request
	// contains N documents, the appender should increment the categorized
	// failure by the same number of documents in the request.
	for _, includeSource := range []docappender.Value{
		docappender.Unset,
		docappender.True,
		docappender.False,
	} {
		for _, sc := range []int{
			http.StatusBadRequest,
			http.StatusForbidden,
			http.StatusTooManyRequests,
			http.StatusInternalServerError,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout,
		} {
			t.Run(strconv.Itoa(sc)+"/"+strconv.Itoa(int(includeSource)), func(t *testing.T) {
				var bytesTotal int64
				var bytesUncompressedTotal int64
				client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
					bytesTotal += r.ContentLength
					_, _, stat := docappendertest.DecodeBulkRequestWithStats(r)
					bytesUncompressedTotal += stat.UncompressedBytes
					w.WriteHeader(sc)
					w.Write(originalError)
				})

				rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
					func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
						return metricdata.DeltaTemporality
					},
				))

				indexer, err := docappender.New(client, docappender.Config{
					FlushInterval:        time.Minute,
					IncludeSourceOnError: includeSource,
					MeterProvider:        sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
				})
				require.NoError(t, err)
				defer indexer.Close(context.Background())

				// Send 3 docs, ensure that metrics are always in the unit of documents, not requests.
				docs := 3
				for range docs {
					addMinimalDoc(t, indexer, "logs-foo-testing")
				}

				// Closing the indexer flushes enqueued documents.
				err = indexer.Close(context.Background())
				switch includeSource {
				case docappender.False, docappender.True:
					// include_source=false is implemented in ES so we just assert we're not
					// tampering with the error message
					errMsg := fmt.Sprintf("flush failed (%d): %s", sc, originalError)
					require.EqualError(t, err, errMsg)
				case docappender.Unset:
					errMsg := fmt.Sprintf("flush failed (%d): %s", sc, reducedError)
					require.EqualError(t, err, errMsg)
				default:
					t.Fatal("unknown include source setting")
				}

				var status string
				switch {
				case sc == 429:
					status = "TooMany"
				case sc >= 500:
					status = "FailedServer"
				case sc >= 400 && sc != 429:
					status = "FailedClient"
				}

				var rm metricdata.ResourceMetrics
				assert.NoError(t, rdr.Collect(context.Background(), &rm))

				var asserted atomic.Int64
				docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
					switch m.Name {
					case "elasticsearch.events.count":
						asserted.Add(1)
						counter := m.Data.(metricdata.Sum[int64])
						for _, dp := range counter.DataPoints {
							assert.Equal(t, int64(docs), dp.Value)
						}
					case "elasticsearch.events.queued":
						asserted.Add(1)
						counter := m.Data.(metricdata.Sum[int64])
						for _, dp := range counter.DataPoints {
							assert.Equal(t, int64(0), dp.Value)
						}
					case "elasticsearch.bulk_requests.count":
						asserted.Add(1)
						counter := m.Data.(metricdata.Sum[int64])
						for _, dp := range counter.DataPoints {
							assert.Equal(t, int64(1), dp.Value)
						}
					case "elasticsearch.bulk_requests.available":
						asserted.Add(1)
						counter := m.Data.(metricdata.Sum[int64])
						for _, dp := range counter.DataPoints {
							assert.Equal(t, int64(0), dp.Value)
						}
					case "elasticsearch.flushed.bytes":
						asserted.Add(1)
						counter := m.Data.(metricdata.Sum[int64])
						for _, dp := range counter.DataPoints {
							assert.Equal(t, int64(bytesTotal), dp.Value)
						}
					case "elasticsearch.flushed.uncompressed.bytes":
						asserted.Add(1)
						counter := m.Data.(metricdata.Sum[int64])
						for _, dp := range counter.DataPoints {
							assert.Equal(t, int64(bytesUncompressedTotal), dp.Value)
						}
					case "elasticsearch.events.processed":
						asserted.Add(1)
						indexerAttrs := attribute.NewSet(
							attribute.String("status", status),
							semconv.HTTPResponseStatusCode(sc),
						)
						counter := m.Data.(metricdata.Sum[int64])
						for _, dp := range counter.DataPoints {
							metricdatatest.AssertHasAttributes(t, dp, indexerAttrs.ToSlice()...)
							status, exist := dp.Attributes.Value(attribute.Key("status"))
							assert.True(t, exist)
							switch status.AsString() {
							case "FailedClient":
								assert.Equal(t, int64(docs), dp.Value)
							case "FailedServer":
								assert.Equal(t, int64(docs), dp.Value)
							case "TooMany":
								assert.Equal(t, int64(docs), dp.Value)
							default:
								assert.FailNow(t, "Unexpected metric with status: "+status.AsString())
							}
						}
					}
				})
				assert.Equal(t, int64(7), asserted.Load())
			})
		}
	}
}

func TestAppenderIndexFailedLogging(t *testing.T) {
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, result := docappendertest.DecodeBulkRequest(r)
		for i, item := range result.Items {
			itemResp := item["create"]
			itemResp.Index = "an_index"
			switch i % 5 {
			case 0:
				itemResp.Error.Type = "error_type"
				itemResp.Error.Reason = "error_reason_even. Preview of field's value: 'abc def ghi'"
			case 1:
				itemResp.Error.Type = "error_type2"
				itemResp.Error.Reason = "error_reason_odd. Preview of field's value: some field value"
			case 2:
				itemResp.Error.Type = "unavailable_shards_exception"
				itemResp.Error.Reason = "this reason should not be logged"
			case 3:
				itemResp.Error.Type = "x_content_parse_exception"
				itemResp.Error.Reason = "this reason should not be logged"
			case 4:
				itemResp.Error.Type = "document_parsing_exception"
				itemResp.Error.Reason = "this reason should not be logged"
			}
			item["create"] = itemResp
		}
		result.HasErrors = true
		json.NewEncoder(w).Encode(result)
	})

	core, observed := observer.New(zap.NewAtomicLevelAt(zapcore.DebugLevel))
	indexer, err := docappender.New(client, docappender.Config{
		FlushBytes: 5000,
		Logger:     zap.New(core),
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	const N = 5 * 2
	for range N {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}
	err = indexer.Close(context.Background())
	assert.NoError(t, err)

	entries := observed.FilterMessageSnippet("failed to index").TakeAll()
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Message < entries[j].Message
	})
	require.Len(t, entries, N/2)
	assert.Equal(t, "failed to index documents in 'an_index' (document_parsing_exception): ", entries[0].Message)
	assert.Equal(t, int64(2), entries[0].Context[0].Integer)
	assert.Equal(t, "failed to index documents in 'an_index' (error_type): ", entries[1].Message)
	assert.Equal(t, int64(2), entries[1].Context[0].Integer)
	assert.Equal(t, "failed to index documents in 'an_index' (error_type2): ", entries[2].Message)
	assert.Equal(t, int64(2), entries[2].Context[0].Integer)
	assert.Equal(t, "failed to index documents in 'an_index' (unavailable_shards_exception): ", entries[3].Message)
	assert.Equal(t, int64(2), entries[3].Context[0].Integer)
	assert.Equal(t, "failed to index documents in 'an_index' (x_content_parse_exception): ", entries[4].Message)
	assert.Equal(t, int64(2), entries[4].Context[0].Integer)
}

func TestAppenderRetryLimit(t *testing.T) {
	var failedCount atomic.Int32
	var done atomic.Bool
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, result := docappendertest.DecodeBulkRequest(r)
		switch failedCount.Add(1) {
		case 1:
			// Fail logs-foo-testing1 to ensure retries are working
			require.Len(t, result.Items, 2)
			for i, item := range result.Items {
				if i == 1 {
					itemResp := item["create"]
					itemResp.Status = http.StatusTooManyRequests
					item["create"] = itemResp
				}
			}
			json.NewEncoder(w).Encode(result)
			return
		case 2:
			// Fail logs-foo-testing2 to test the max retries setting
			require.Len(t, result.Items, 2, result.Items)
			assert.Equal(t, "logs-foo-testing1", result.Items[0]["create"].Index)
			assert.Equal(t, "logs-foo-testing2", result.Items[1]["create"].Index)

			for i, item := range result.Items {
				if i == 1 {
					itemResp := item["create"]
					itemResp.Status = http.StatusTooManyRequests
					item["create"] = itemResp
				}
			}
			json.NewEncoder(w).Encode(result)
			return
		case 3:
			// Fail all events
			// logs-foo-testing2 should not be retried because above the max setting
			// logs-foo-testing3 should be retried normally in the next request
			require.Len(t, result.Items, 2)
			assert.Equal(t, "logs-foo-testing2", result.Items[0]["create"].Index)
			assert.Equal(t, "logs-foo-testing3", result.Items[1]["create"].Index)

			for _, item := range result.Items {
				itemResp := item["create"]
				itemResp.Status = http.StatusTooManyRequests
				item["create"] = itemResp
			}
			json.NewEncoder(w).Encode(result)
			return
		}
		// logs-foo-testing2 dropped
		// logs-foo-testing3 retried
		// logs-foo-testing4 new event
		require.Len(t, result.Items, 2)
		assert.Equal(t, "logs-foo-testing3", result.Items[0]["create"].Index)
		assert.Equal(t, "logs-foo-testing4", result.Items[1]["create"].Index)
		json.NewEncoder(w).Encode(result)
		done.Store(true)
	})

	indexer, err := docappender.New(client, docappender.Config{
		MaxRequests:        1,
		MaxDocumentRetries: 1,
		FlushInterval:      100 * time.Millisecond,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	addDoc(t, indexer, "logs-foo-testing0")
	addDoc(t, indexer, "logs-foo-testing1")

	require.Eventually(t, func() bool {
		return failedCount.Load() == 1
	}, 2*time.Second, 50*time.Millisecond, "timed out waiting for first flush request to fail")

	addMinimalDoc(t, indexer, "logs-foo-testing2")

	require.Eventually(t, func() bool {
		return failedCount.Load() == 2
	}, 2*time.Second, 50*time.Millisecond, "timed out waiting for second flush request to fail")

	addMinimalDoc(t, indexer, "logs-foo-testing3")

	require.Eventually(t, func() bool {
		return failedCount.Load() == 3
	}, 2*time.Second, 50*time.Millisecond, "timed out waiting for third flush request to fail")

	addMinimalDoc(t, indexer, "logs-foo-testing4")

	require.Eventually(t, func() bool {
		return done.Load()
	}, 2*time.Second, 50*time.Millisecond, "timed out waiting for last flush request to finish")

	err = indexer.Close(context.Background())
	assert.NoError(t, err)
}

func TestAppenderRetryFlushOnClose(t *testing.T) {
	var failedCount atomic.Int32
	var done atomic.Bool
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, result := docappendertest.DecodeBulkRequest(r)
		switch failedCount.Add(1) {
		case 1:
			// Fail logs-foo-testing1 to ensure retries are working
			require.Len(t, result.Items, 2)
			for i, item := range result.Items {
				if i == 1 {
					itemResp := item["create"]
					itemResp.Status = http.StatusTooManyRequests
					item["create"] = itemResp
				}
			}
			json.NewEncoder(w).Encode(result)
			return
		}
		require.Len(t, result.Items, 1)
		assert.Equal(t, "logs-foo-testing1", result.Items[0]["create"].Index)
		json.NewEncoder(w).Encode(result)
		done.Store(true)
	})

	indexer, err := docappender.New(client, docappender.Config{
		MaxRequests:        10,
		MaxDocumentRetries: 1,
		FlushInterval:      100 * time.Millisecond,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	addDoc(t, indexer, "logs-foo-testing0")
	addDoc(t, indexer, "logs-foo-testing1")

	require.Eventually(t, func() bool {
		return failedCount.Load() == 1
	}, 2*time.Second, 50*time.Millisecond, "timed out waiting for first flush request to fail")

	assert.NoError(t, indexer.Close(context.Background()))

	require.Eventually(t, func() bool {
		return done.Load()
	}, 2*time.Second, 50*time.Millisecond, "timed out waiting for last flush request to finish")
}

func TestAppenderRetryDocument(t *testing.T) {
	testCases := map[string]struct {
		cfg docappender.Config
	}{
		"nocompression": {
			cfg: docappender.Config{
				MaxRequests:        1,
				MaxDocumentRetries: 100,
				FlushInterval:      100 * time.Millisecond,
			},
		},
		"gzip": {
			cfg: docappender.Config{
				MaxRequests:        1,
				MaxDocumentRetries: 100,
				FlushInterval:      100 * time.Millisecond,
				CompressionLevel:   gzip.BestCompression,
			},
		},
		// As populateFailedDocsInput reuses some code as document retry, ensure that they work together.
		"nocompression,populateFailedDocsInput": {
			cfg: docappender.Config{
				MaxRequests:             1,
				MaxDocumentRetries:      100,
				FlushInterval:           100 * time.Millisecond,
				PopulateFailedDocsInput: true,
			},
		},
		"gzip,populateFailedDocsInput": {
			cfg: docappender.Config{
				MaxRequests:             1,
				MaxDocumentRetries:      100,
				FlushInterval:           100 * time.Millisecond,
				CompressionLevel:        gzip.BestCompression,
				PopulateFailedDocsInput: true,
			},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
				func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
					return metricdata.DeltaTemporality
				},
			))
			var rm metricdata.ResourceMetrics

			var failedCount atomic.Int32
			var done atomic.Bool
			client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
				_, result := docappendertest.DecodeBulkRequest(r)
				switch failedCount.Add(1) {
				case 1:
					require.Len(t, result.Items, 10)
					for i, item := range result.Items {
						switch i {
						case 0, 4, 5, 6, 9:
							itemResp := item["create"]
							itemResp.Status = http.StatusTooManyRequests
							item["create"] = itemResp
						}
					}
					json.NewEncoder(w).Encode(result)
					return
				case 2:
					require.Len(t, result.Items, 7)
					assert.Equal(t, "logs-foo-testing0", result.Items[0]["create"].Index)
					assert.Equal(t, "logs-foo-testing4", result.Items[1]["create"].Index)
					assert.Equal(t, "logs-foo-testing5", result.Items[2]["create"].Index)
					assert.Equal(t, "logs-foo-testing6", result.Items[3]["create"].Index)
					assert.Equal(t, "logs-foo-testing9", result.Items[4]["create"].Index)
					assert.Equal(t, "logs-foo-testing10", result.Items[5]["create"].Index)
					assert.Equal(t, "logs-foo-testing11", result.Items[6]["create"].Index)

					for i, item := range result.Items {
						switch i {
						case 0, 1, 3, 5, 6:
							itemResp := item["create"]
							itemResp.Status = http.StatusTooManyRequests
							item["create"] = itemResp
						}
					}
					json.NewEncoder(w).Encode(result)
					return

				}
				require.Len(t, result.Items, 6)
				assert.Equal(t, "logs-foo-testing0", result.Items[0]["create"].Index)
				assert.Equal(t, "logs-foo-testing4", result.Items[1]["create"].Index)
				assert.Equal(t, "logs-foo-testing6", result.Items[2]["create"].Index)
				assert.Equal(t, "logs-foo-testing10", result.Items[3]["create"].Index)
				assert.Equal(t, "logs-foo-testing11", result.Items[4]["create"].Index)
				assert.Equal(t, "logs-foo-testing12", result.Items[5]["create"].Index)
				json.NewEncoder(w).Encode(result)
				done.Store(true)
			})

			tc.cfg.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr))
			indexer, err := docappender.New(client, tc.cfg)
			require.NoError(t, err)
			defer indexer.Close(context.Background())

			const N = 10
			for i := 0; i < N; i++ {
				addDoc(t, indexer, "logs-foo-testing"+strconv.Itoa(i))
			}

			require.Eventually(t, func() bool {
				return failedCount.Load() == 1
			}, 2*time.Second, 50*time.Millisecond, "timed out waiting for first flush request to fail")

			assert.NoError(t, rdr.Collect(context.Background(), &rm))

			var asserted atomic.Int64
			assertCounter := docappendertest.NewAssertCounter(t, &asserted)
			docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
				switch m.Name {
				case "elasticsearch.events.retried":
					assertCounter(m, 5, attribute.NewSet(
						attribute.Int("greatest_retry", 1),
					))
				}
			})
			assert.Equal(t, int64(1), asserted.Load())

			addMinimalDoc(t, indexer, "logs-foo-testing10")
			addMinimalDoc(t, indexer, "logs-foo-testing11")

			require.Eventually(t, func() bool {
				return failedCount.Load() == 2
			}, 2*time.Second, 50*time.Millisecond, "timed out waiting for first flush request to fail")

			assert.NoError(t, rdr.Collect(context.Background(), &rm))

			assertCounter = docappendertest.NewAssertCounter(t, &asserted)
			docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
				switch m.Name {
				case "elasticsearch.events.retried":
					assertCounter(m, 5, attribute.NewSet(
						attribute.Int("greatest_retry", 2),
					))
				}
			})
			assert.Equal(t, int64(2), asserted.Load())

			addMinimalDoc(t, indexer, "logs-foo-testing12")

			require.Eventually(t, func() bool {
				return done.Load()
			}, 2*time.Second, 50*time.Millisecond, "timed out waiting for second flush request to finish")

			err = indexer.Close(context.Background())
			assert.NoError(t, err)
		})
	}
}

func TestAppenderRetryDocument_RetryOnDocumentStatus(t *testing.T) {
	testCases := map[string]struct {
		status                int
		expectedDocsInRequest []int // at index i stores the number of documents in the i-th request
		cfg                   docappender.Config
	}{
		"should retry": {
			status:                500,
			expectedDocsInRequest: []int{1, 2, 1}, // 3rd request is triggered by indexer close
			cfg: docappender.Config{
				MaxRequests:           1,
				MaxDocumentRetries:    1,
				FlushInterval:         100 * time.Millisecond,
				RetryOnDocumentStatus: []int{429, 500},
			},
		},
		"should not retry": {
			status:                500,
			expectedDocsInRequest: []int{1, 1},
			cfg: docappender.Config{
				MaxRequests:           1,
				MaxDocumentRetries:    1,
				FlushInterval:         100 * time.Millisecond,
				RetryOnDocumentStatus: []int{429},
			},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var failedCount atomic.Int32
			client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
				_, result := docappendertest.DecodeBulkRequest(r)
				attempt := failedCount.Add(1) - 1
				require.Len(t, result.Items, tc.expectedDocsInRequest[attempt])
				for _, item := range result.Items {
					itemResp := item["create"]
					itemResp.Status = tc.status
					item["create"] = itemResp
				}
				json.NewEncoder(w).Encode(result)
			})

			indexer, err := docappender.New(client, tc.cfg)
			require.NoError(t, err)
			defer indexer.Close(context.Background())

			addMinimalDoc(t, indexer, "logs-foo-testing1")

			require.Eventually(t, func() bool {
				return failedCount.Load() == 1
			}, 2*time.Second, 50*time.Millisecond, "timed out waiting for first flush request to fail")

			addMinimalDoc(t, indexer, "logs-foo-testing2")

			require.Eventually(t, func() bool {
				return failedCount.Load() == 2
			}, 2*time.Second, 50*time.Millisecond, "timed out waiting for first flush request to fail")

			err = indexer.Close(context.Background())
			assert.NoError(t, err)
		})
	}
}

func TestAppenderCloseFlushContext(t *testing.T) {
	srvctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-srvctx.Done():
		case <-r.Context().Done():
		}
	})
	indexer, err := docappender.New(client, docappender.Config{
		FlushInterval: time.Millisecond,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	addMinimalDoc(t, indexer, "logs-foo-testing")

	errch := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		errch <- indexer.Close(ctx)
	}()

	// Should be blocked in flush.
	select {
	case err := <-errch:
		t.Fatalf("unexpected return from indexer.Close: %s", err)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-errch:
		assert.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for flush to unblock")
	}
}

func TestAppenderCloseInterruptAdd(t *testing.T) {
	srvctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-srvctx.Done():
		case <-r.Context().Done():
		}
	})

	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.DeltaTemporality
		},
	))

	documentBufferSize := 100
	indexer, err := docappender.New(client, docappender.Config{
		// Set FlushBytes to 1 so a single document causes a flush.
		FlushBytes:         1,
		DocumentBufferSize: documentBufferSize,
		MeterProvider:      sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	var rm metricdata.ResourceMetrics
	assert.NoError(t, rdr.Collect(context.Background(), &rm))

	var availableBulkRequests int
	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		if m.Name == "elasticsearch.bulk_requests.available" {
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				availableBulkRequests = int(dp.Value)
			}
		}
	})

	// Fill up all the bulk requests and the buffered channel.
	for n := int64(availableBulkRequests) + int64(documentBufferSize); n >= 0; n-- {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}

	// Call Add again; this should block, as all bulk requests are blocked and the buffered channel is full.
	readInvoked := make(chan struct{})
	added := make(chan error, 1)
	addContext, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		added <- indexer.Add(addContext, "logs-foo-testing", readerFunc(func(w io.Writer) (int64, error) {
			close(readInvoked)
			n, err := w.Write([]byte("{}"))
			return int64(n), err
		}))
	}()

	// Add should block, and the Reader should not be invoked.
	select {
	case err := <-added:
		t.Fatal("Add returned unexpectedly", err)
	case <-time.After(50 * time.Millisecond):
	}
	select {
	case <-readInvoked:
		t.Fatal("Reader invoked unexpectedly", err)
	case <-time.After(50 * time.Millisecond):
	}

	// Close should block waiting for the enqueued documents to be flushed, but
	// must honour the given context and not block forever.
	closed := make(chan error, 1)
	closeContext, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		closed <- indexer.Close(closeContext)
	}()
	select {
	case err := <-closed:
		t.Fatal("Add returned unexpectedly", err)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-closed:
		// Since the bulk_indexers are blocked by the Elasticsearch _bulk,
		// The context is cancelled and it may return `context canceled` or
		// `cancelled by appender.close`.
		assert.ErrorContains(t, err, "failed to execute the request")
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Close to return")
	}
	select {
	case err := <-added:
		assert.ErrorIs(t, err, docappender.ErrClosed)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Add to return")
	}
}

type readerFunc func(io.Writer) (n int64, err error)

func (f readerFunc) WriteTo(p io.Writer) (n int64, err error) {
	return f(p)
}

func TestAppenderFlushGoroutineStopped(t *testing.T) {
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, result := docappendertest.DecodeBulkRequest(r)
		json.NewEncoder(w).Encode(result)
	})

	indexer, err := docappender.New(client, docappender.Config{FlushBytes: 1})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	before := runtime.NumGoroutine()
	for i := 0; i < 100; i++ {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}

	var after int
	deadline := time.Now().Add(10 * time.Second)
	for after > before && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
		after = runtime.NumGoroutine()
	}
	assert.GreaterOrEqual(t, before, after, "Leaked %d goroutines", after-before)
}

func TestAppenderUnknownResponseFields(t *testing.T) {
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"ingest_took":123,"items":[{"create":{"status":201}}],"took":1}`))
	})
	indexer, err := docappender.New(client, docappender.Config{})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	addMinimalDoc(t, indexer, "logs-foo-testing")

	err = indexer.Close(context.Background())
	assert.NoError(t, err)
}

// This test ensures that all the channel items are consumed and indexed when the indexer is closed.
func TestAppenderCloseBusyIndexer(t *testing.T) {
	var bytesTotal int64
	var bytesUncompressedTotal int64
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		bytesTotal += r.ContentLength
		_, result, stat := docappendertest.DecodeBulkRequestWithStats(r)
		bytesUncompressedTotal = stat.UncompressedBytes
		json.NewEncoder(w).Encode(result)
	})

	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.DeltaTemporality
		},
	))

	indexer, err := docappender.New(client, docappender.Config{
		MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
	})
	require.NoError(t, err)
	t.Cleanup(func() { indexer.Close(context.Background()) })

	const N = 5000
	for i := 0; i < N; i++ {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}

	assert.NoError(t, indexer.Close(context.Background()))

	var rm metricdata.ResourceMetrics
	assert.NoError(t, rdr.Collect(context.Background(), &rm))

	docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
		switch n := m.Name; n {
		case "elasticsearch.events.count":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(N), dp.Value)
			}
		case "elasticsearch.events.processed":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				status, exist := dp.Attributes.Value(attribute.Key("status"))
				assert.True(t, exist)
				switch status.AsString() {
				case "Success":
					assert.Equal(t, int64(N), dp.Value)
				default:
					assert.FailNow(t, "Unexpected metric with status: "+status.AsString())
				}
			}
		case "elasticsearch.bulk_requests.count":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(1), dp.Value)
			}
		case "elasticsearch.bulk_requests.available":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(0), dp.Value)
			}
		case "elasticsearch.flushed.bytes":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(bytesTotal), dp.Value)
			}
		case "elasticsearch.flushed.uncompressed.bytes":
			counter := m.Data.(metricdata.Sum[int64])
			for _, dp := range counter.DataPoints {
				assert.Equal(t, int64(bytesUncompressedTotal), dp.Value)
			}
		}
	})
}

func TestAppenderPipeline(t *testing.T) {
	const expected = "my_pipeline"
	var actual string
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		actual = r.URL.Query().Get("pipeline")
		_, result := docappendertest.DecodeBulkRequest(r)
		json.NewEncoder(w).Encode(result)
	})
	indexer, err := docappender.New(client, docappender.Config{
		FlushInterval: time.Minute,
		Pipeline:      expected,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	err = indexer.Add(context.Background(), "logs-foo-testing", newJSONReader(map[string]any{
		"@timestamp":            time.Unix(123, 456789111).UTC().Format(docappendertest.TimestampFormat),
		"data_stream.type":      "logs",
		"data_stream.dataset":   "foo",
		"data_stream.namespace": "testing",
	}))
	require.NoError(t, err)

	// Closing the indexer flushes enqueued documents.
	err = indexer.Close(context.Background())
	require.NoError(t, err)

	assert.Equal(t, expected, actual)
}

func TestAppenderRequireDataStream(t *testing.T) {
	const expected = "true"
	var actual string
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		actual = r.URL.Query().Get("require_data_stream")
		_, result := docappendertest.DecodeBulkRequest(r)
		json.NewEncoder(w).Encode(result)
	})
	indexer, err := docappender.New(client, docappender.Config{
		FlushInterval:     time.Minute,
		RequireDataStream: true,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	err = indexer.Add(context.Background(), "logs-foo-testing", newJSONReader(map[string]any{
		"@timestamp":            time.Unix(123, 456789111).UTC().Format(docappendertest.TimestampFormat),
		"data_stream.type":      "logs",
		"data_stream.dataset":   "foo",
		"data_stream.namespace": "testing",
	}))
	require.NoError(t, err)

	// Closing the indexer flushes enqueued documents.
	err = indexer.Close(context.Background())
	require.NoError(t, err)

	assert.Equal(t, expected, actual)
}

func TestAppenderIncludeSource(t *testing.T) {
	for name, tc := range map[string]struct {
		includeSource docappender.Value
		expected      string
	}{
		"true": {
			includeSource: docappender.True,
			expected:      "true",
		},
		"false": {
			includeSource: docappender.False,
			expected:      "false",
		},
	} {
		t.Run(name, func(t *testing.T) {
			client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, tc.expected, r.URL.Query().Get("include_source_on_error"))
				_, result := docappendertest.DecodeBulkRequest(r)
				json.NewEncoder(w).Encode(result)
			})
			indexer, err := docappender.New(client, docappender.Config{
				FlushInterval:        time.Minute,
				IncludeSourceOnError: tc.includeSource,
			})
			require.NoError(t, err)
			defer indexer.Close(context.Background())

			err = indexer.Add(context.Background(), "logs-foo-testing", newJSONReader(map[string]any{
				"@timestamp":            time.Unix(123, 456789111).UTC().Format(docappendertest.TimestampFormat),
				"data_stream.type":      "logs",
				"data_stream.dataset":   "foo",
				"data_stream.namespace": "testing",
			}))
			require.NoError(t, err)

			// Closing the indexer flushes enqueued documents.
			err = indexer.Close(context.Background())
			require.NoError(t, err)
		})
	}
}

func TestAppenderScaling(t *testing.T) {
	newIndexer := func(t *testing.T, cfg docappender.Config) *docappender.Appender {
		t.Helper()
		client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
			_, result := docappendertest.DecodeBulkRequest(r)
			json.NewEncoder(w).Encode(result)
		})
		indexer, err := docappender.New(client, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { indexer.Close(context.Background()) })
		return indexer
	}
	sendDocuments := func(t *testing.T, indexer *docappender.Appender, docs int) {
		for i := 0; i < docs; i++ {
			err := indexer.Add(context.Background(), "logs-foo-testing", newJSONReader(map[string]any{
				"@timestamp":            time.Now().Format(docappendertest.TimestampFormat),
				"data_stream.type":      "logs",
				"data_stream.dataset":   "foo",
				"data_stream.namespace": "namespace",
			}))
			require.NoError(t, err)
		}
	}
	waitForScaleUp := func(t *testing.T, indexer *docappender.Appender, n int64) {
		timeout := time.NewTimer(5 * time.Second)
		limit := int64(runtime.GOMAXPROCS(0) / 4)
		for indexer.IndexersActive() < n {
			require.LessOrEqual(t, indexer.IndexersActive(), limit)
			select {
			case <-time.After(10 * time.Millisecond):
			case <-timeout.C:
				require.GreaterOrEqual(t, indexer.IndexersActive(), n)
			}
		}
		assert.Greater(t, indexer.IndexersActive(), int64(0), "No upscales took place")
	}
	waitForScaleDown := func(t *testing.T, indexer *docappender.Appender, rdr *sdkmetric.ManualReader, n int64) {
		timeout := time.NewTimer(5 * time.Second)
		for indexer.IndexersActive() > n {
			require.Greater(t, indexer.IndexersActive(), int64(0))
			select {
			case <-time.After(10 * time.Millisecond):
			case <-timeout.C:
				require.LessOrEqual(t, indexer.IndexersActive(), n)
			}
		}

		var rm metricdata.ResourceMetrics
		assert.NoError(t, rdr.Collect(context.Background(), &rm))

		var indexersDestroyed int64
		for _, m := range rm.ScopeMetrics[0].Metrics {
			if m.Name == "elasticsearch.indexer.destroyed" {
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					indexersDestroyed += dp.Value
				}
			}
		}

		assert.Greater(t, indexersDestroyed, int64(0), "No downscales took place")
		assert.Equal(t, indexer.IndexersActive(), int64(n))
	}
	waitForBulkRequests := func(t *testing.T, indexer *docappender.Appender, rdr *sdkmetric.ManualReader, n int64) {
		bulkRequests := func() int64 {
			var rm metricdata.ResourceMetrics
			assert.NoError(t, rdr.Collect(context.Background(), &rm))

			var res int64
			for _, m := range rm.ScopeMetrics[0].Metrics {
				if m.Name == "elasticsearch.bulk_requests.count" {
					counter := m.Data.(metricdata.Sum[int64])
					for _, dp := range counter.DataPoints {
						res += dp.Value
					}
				}
			}

			return res
		}

		timeout := time.After(time.Second)
		for bulkRequests() < n {
			select {
			case <-time.After(time.Millisecond):
			case <-timeout:
				t.Fatalf("timed out while waiting for documents to be indexed")
			}
		}
	}
	t.Run("DownscaleIdle", func(t *testing.T) {
		rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
			func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
				return metricdata.CumulativeTemporality
			},
		))

		// Override the default GOMAXPROCS, ensuring the active indexers can scale up.
		setGOMAXPROCS(t, 12)
		indexer := newIndexer(t, docappender.Config{
			FlushInterval: time.Millisecond,
			FlushBytes:    1,
			Scaling: docappender.ScalingConfig{
				ScaleUp: docappender.ScaleActionConfig{
					Threshold: 1, CoolDown: 1,
				},
				ScaleDown: docappender.ScaleActionConfig{
					Threshold: 2,
					CoolDown:  time.Millisecond,
				},
				IdleInterval: 50 * time.Millisecond,
			},
			MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		})
		docs := int64(20)
		sendDocuments(t, indexer, int(docs))
		waitForScaleUp(t, indexer, 3)
		waitForScaleDown(t, indexer, rdr, 1)

		assert.Equal(t, int64(1), indexer.IndexersActive())

		var rm metricdata.ResourceMetrics
		assert.NoError(t, rdr.Collect(context.Background(), &rm))

		docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
			switch n := m.Name; n {
			case "elasticsearch.events.queued":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(0), dp.Value)
				}
			case "elasticsearch.events.count":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(docs), dp.Value)
				}
			case "elasticsearch.events.processed":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					status, exist := dp.Attributes.Value(attribute.Key("status"))
					assert.True(t, exist)
					switch status.AsString() {
					case "Success":
						assert.Equal(t, int64(docs), dp.Value)
					default:
						assert.FailNow(t, "Unexpected metric with status: "+status.AsString())
					}
				}
			case "elasticsearch.bulk_requests.count":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(docs), dp.Value)
				}
			case "elasticsearch.indexer.created":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(2), dp.Value)
				}
			case "elasticsearch.indexer.destroyed":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(2), dp.Value)
				}
			case "elasticsearch.bulk_requests.available":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(10), dp.Value)
				}
			case "elasticsearch.bulk_requests.inflight":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(0), dp.Value)
				}
			}
		})
	})
	t.Run("DownscaleActiveLimit", func(t *testing.T) {
		rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
			func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
				return metricdata.CumulativeTemporality
			},
		))

		// Override the default GOMAXPROCS, ensuring the active indexers can scale up.
		setGOMAXPROCS(t, 12)
		indexer := newIndexer(t, docappender.Config{
			FlushInterval: time.Millisecond,
			FlushBytes:    1,
			Scaling: docappender.ScalingConfig{
				ScaleUp: docappender.ScaleActionConfig{
					Threshold: 5,
					CoolDown:  1,
				},
				ScaleDown: docappender.ScaleActionConfig{
					Threshold: 100,
					CoolDown:  time.Minute,
				},
				IdleInterval: 100 * time.Millisecond,
			},
			MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		})
		docs := int64(14)
		sendDocuments(t, indexer, int(docs))
		waitForScaleUp(t, indexer, 3)
		// Set the gomaxprocs to 4, which should result in an activeLimit of 1.
		setGOMAXPROCS(t, 4)
		// Wait for the indexers to scale down from 3 to 1. The downscale cool
		// down of `1m` isn't respected, since the active limit is breached with
		// the gomaxprocs change.
		waitForScaleDown(t, indexer, rdr, 1)
		// Wait for all the documents to be indexed.
		waitForBulkRequests(t, indexer, rdr, docs)

		assert.Equal(t, int64(1), indexer.IndexersActive())

		var rm metricdata.ResourceMetrics
		assert.NoError(t, rdr.Collect(context.Background(), &rm))

		docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
			switch n := m.Name; n {
			case "elasticsearch.events.queued":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(0), dp.Value)
				}
			case "elasticsearch.events.count":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(docs), dp.Value)
				}
			case "elasticsearch.events.processed":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					status, exist := dp.Attributes.Value(attribute.Key("status"))
					assert.True(t, exist)
					switch status.AsString() {
					case "Success":
						assert.Equal(t, int64(docs), dp.Value)
					default:
						assert.FailNow(t, "Unexpected metric with status: "+status.AsString())
					}
				}
			case "elasticsearch.bulk_requests.count":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(docs), dp.Value)
				}
			case "elasticsearch.indexer.created":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(2), dp.Value)
				}
			case "elasticsearch.indexer.destroyed":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(2), dp.Value)
				}
			case "elasticsearch.bulk_requests.available":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(10), dp.Value)
				}
			case "elasticsearch.bulk_requests.inflight":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(0), dp.Value)
				}
			}
		})
	})
	t.Run("UpscaleCooldown", func(t *testing.T) {
		rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
			func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
				return metricdata.CumulativeTemporality
			},
		))

		// Override the default GOMAXPROCS, ensuring the active indexers can scale up.
		setGOMAXPROCS(t, 12)
		indexer := newIndexer(t, docappender.Config{
			FlushInterval: time.Millisecond,
			FlushBytes:    1,
			Scaling: docappender.ScalingConfig{
				ScaleUp: docappender.ScaleActionConfig{
					Threshold: 10,
					CoolDown:  time.Minute,
				},
				ScaleDown: docappender.ScaleActionConfig{
					Threshold: 10,
					CoolDown:  time.Minute,
				},
				IdleInterval: 100 * time.Millisecond,
			},
			MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		})
		docs := int64(50)
		sendDocuments(t, indexer, int(docs))
		waitForScaleUp(t, indexer, 2)
		waitForBulkRequests(t, indexer, rdr, docs)
		assert.Equal(t, int64(2), indexer.IndexersActive())
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		assert.NoError(t, indexer.Close(ctx))

		var rm metricdata.ResourceMetrics
		assert.NoError(t, rdr.Collect(context.Background(), &rm))

		docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
			switch n := m.Name; n {
			case "elasticsearch.events.queued":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(0), dp.Value)
				}
			case "elasticsearch.events.count":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(docs), dp.Value)
				}
			case "elasticsearch.events.processed":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					status, exist := dp.Attributes.Value(attribute.Key("status"))
					assert.True(t, exist)
					switch status.AsString() {
					case "Success":
						assert.Equal(t, int64(docs), dp.Value)
					default:
						assert.FailNow(t, "Unexpected metric with status: "+status.AsString())
					}
				}
			case "elasticsearch.bulk_requests.count":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(docs), dp.Value)
				}
			case "elasticsearch.indexer.created":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(1), dp.Value)
				}
			case "elasticsearch.indexer.destroyed":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(0), dp.Value)
				}
			case "elasticsearch.bulk_requests.available":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(0), dp.Value)
				}
			case "elasticsearch.bulk_requests.inflight":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(0), dp.Value)
				}
			}
		})
	})
	t.Run("Downscale429Rate", func(t *testing.T) {
		rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
			func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
				return metricdata.CumulativeTemporality
			},
		))

		// Override the default GOMAXPROCS, ensuring the active indexers can scale up.
		setGOMAXPROCS(t, 12)
		var mu sync.RWMutex
		var tooMany bool // must be accessed with the mutex held.
		client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
			_, result := docappendertest.DecodeBulkRequest(r)
			mu.RLock()
			tooManyResp := tooMany
			mu.RUnlock()
			if tooManyResp {
				result.HasErrors = true
				for i := 0; i < len(result.Items); i++ {
					item := result.Items[i]
					resp := item["create"]
					resp.Status = http.StatusTooManyRequests
					item["create"] = resp
				}
			}
			json.NewEncoder(w).Encode(result)
		})
		indexer, err := docappender.New(client, docappender.Config{
			FlushInterval: time.Millisecond,
			FlushBytes:    1,
			Scaling: docappender.ScalingConfig{
				ScaleUp: docappender.ScaleActionConfig{
					Threshold: 5, CoolDown: 1,
				},
				ScaleDown: docappender.ScaleActionConfig{
					Threshold: 100, CoolDown: 100 * time.Millisecond,
				},
				IdleInterval: 100 * time.Millisecond,
			},
			MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		})
		require.NoError(t, err)
		t.Cleanup(func() { indexer.Close(context.Background()) })
		docs := int64(20)
		sendDocuments(t, indexer, int(docs))
		waitForScaleUp(t, indexer, 3)
		waitForBulkRequests(t, indexer, rdr, docs)

		// Make the mocked elasticsaerch return 429 responses and wait for the
		// active indexers to be scaled down to the minimum.
		mu.Lock()
		tooMany = true
		mu.Unlock()
		docs += 5
		sendDocuments(t, indexer, 5)
		waitForScaleDown(t, indexer, rdr, 1)
		waitForBulkRequests(t, indexer, rdr, docs)

		// index 600 documents and ensure that scale ups happen to the maximum after
		// the threshold is exceeded.
		mu.Lock()
		tooMany = false
		mu.Unlock()
		docs += 600
		sendDocuments(t, indexer, 600)
		waitForScaleUp(t, indexer, 3)
		waitForBulkRequests(t, indexer, rdr, docs)
		assert.Equal(t, int64(3), indexer.IndexersActive())
		var rm metricdata.ResourceMetrics
		assert.NoError(t, rdr.Collect(context.Background(), &rm))
		docappendertest.AssertOTelMetrics(t, rm.ScopeMetrics[0].Metrics, func(m metricdata.Metrics) {
			switch n := m.Name; n {
			case "elasticsearch.indexer.created":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(4), dp.Value)
				}
			case "elasticsearch.indexer.destroyed":
				counter := m.Data.(metricdata.Sum[int64])
				for _, dp := range counter.DataPoints {
					assert.Equal(t, int64(2), dp.Value)
				}
			}
		})
	})
}

func setGOMAXPROCS(t *testing.T, new int) {
	t.Helper()
	old := runtime.GOMAXPROCS(0)
	t.Cleanup(func() {
		runtime.GOMAXPROCS(old)
	})
	runtime.GOMAXPROCS(new)
}

func addMinimalDoc(t testing.TB, indexer *docappender.Appender, index string) {
	err := indexer.Add(context.Background(), index, newJSONReader(map[string]any{
		"@timestamp": time.Now().Format(docappendertest.TimestampFormat),
	}))
	require.NoError(t, err)
}

func addDoc(t testing.TB, indexer *docappender.Appender, index string) {
	err := indexer.Add(context.Background(), index, newJSONReader(map[string]any{
		"@timestamp": time.Now().Format(docappendertest.TimestampFormat),
		"agent":      map[string]any{"name": strings.Repeat("foobar", 1000)},
	}))
	require.NoError(t, err)
}

func newJSONReader(v any) *bytes.Reader {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return bytes.NewReader(data)
}

func TestAppenderOtelTracing(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		testTracedAppend(t, 200, sdktrace.Status{
			Code:        codes.Ok,
			Description: "",
		})
	})
	t.Run("failure", func(t *testing.T) {
		testTracedAppend(t, 400, sdktrace.Status{
			Code:        codes.Error,
			Description: "bulk indexing request failed",
		})
	})
}

func testTracedAppend(t *testing.T, responseCode int, status sdktrace.Status) {
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(responseCode)
		_, result := docappendertest.DecodeBulkRequest(r)
		json.NewEncoder(w).Encode(result)
	})

	core, observed := observer.New(zap.NewAtomicLevelAt(zapcore.DebugLevel))

	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exp),
	)
	defer tp.Shutdown(context.Background())

	indexer, err := docappender.New(client, docappender.Config{
		FlushInterval:  time.Minute,
		Logger:         zap.New(core),
		TracerProvider: tp,
	})
	require.NoError(t, err)
	defer indexer.Close(context.Background())

	const N = 100
	for i := 0; i < N; i++ {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}

	// Closing the indexer flushes enqueued documents.
	_ = indexer.Close(context.Background())

	spans := exp.GetSpans()
	assert.NotEmpty(t, spans)

	gotSpan := spans[0]
	assert.Equal(t, "docappender.flush", gotSpan.Name)
	assert.Equal(t, status, gotSpan.Status)

	for _, a := range gotSpan.Attributes {
		if a.Key == "documents" {
			assert.Equal(t, int64(N), a.Value.AsInt64())
		}
	}

	correlatedLogs := observed.FilterFieldKey("traceId").All()
	assert.NotEmpty(t, correlatedLogs)

	log := correlatedLogs[0]
	expectedTraceID := gotSpan.SpanContext.TraceID().String()
	assert.Equal(t, expectedTraceID, log.ContextMap()["traceId"])
	expectedSpanID := gotSpan.SpanContext.SpanID().String()
	assert.Equal(t, expectedSpanID, log.ContextMap()["spanId"])
}

type countingStaticBody struct {
	payload []byte
	written atomic.Int64
}

func (b *countingStaticBody) WriteTo(w io.Writer) (int64, error) {
	n, err := w.Write(b.payload)
	b.written.Add(1)
	return int64(n), err
}

func TestAppenderAddNoAlloc(t *testing.T) {
	for _, tc := range []struct {
		name  string
		attrs attribute.Set
	}{
		{name: "EmptyAttrs"},
		{name: "WithAttrs", attrs: attribute.NewSet(attribute.String("service", "test"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flushed := make(chan struct{}, 8)
			client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
				_, result := docappendertest.DecodeBulkRequest(r)
				_ = json.NewEncoder(w).Encode(result)
				select {
				case flushed <- struct{}{}:
				default:
				}
			})

			rdr := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr))
			defer func() { _ = mp.Shutdown(context.Background()) }()

			const maxRequests = 1
			indexer, err := docappender.New(client, docappender.Config{
				CompressionLevel:   gzip.NoCompression,
				FlushBytes:         64 * 1024,
				FlushInterval:      time.Hour,
				MaxRequests:        maxRequests,
				DocumentBufferSize: 1024,
				Scaling:            docappender.ScalingConfig{Disabled: true},
				MeterProvider:      mp,
				MetricAttributes:   tc.attrs,
			})
			require.NoError(t, err)
			defer func() { _ = indexer.Close(context.Background()) }()

			body := &countingStaticBody{
				payload: []byte(`{"@timestamp":"2026-12-15T11:54:00.123Z","message":"hello world"}`),
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			// Fill until one batch flushes so the pooled BulkIndexer buffer and
			// OTel metric maps are warmed up before measuring allocations.
			var warmupDocs int64
			for {
				select {
				case <-flushed:
					goto warmupFlushed
				default:
				}
				require.NoError(t, indexer.Add(ctx, "logs-generic.otel-default", body))
				warmupDocs++
				require.Less(t, warmupDocs, int64(2000), "expected warmup flush")
			}
		warmupFlushed:
			// Drain any tail items into the re-acquired warmed-up BulkIndexer,
			// plus one extra item in case the flush occurred cleanly at the boundary.
			require.NoError(t, indexer.Add(ctx, "logs-generic.otel-default", body))
			warmupDocs++
			require.Eventually(t, func() bool {
				return body.written.Load() >= warmupDocs
			}, 5*time.Second, time.Millisecond)

			// Add 50 small documents (~6 KB total, well below FlushBytes=64 KB)
			// so no flush or buffer growth occurs during measurement.
			allocs := testing.AllocsPerRun(50, func() {
				if err := indexer.Add(ctx, "logs-generic.otel-default", body); err != nil {
					t.Fatal(err)
				}
			})
			assert.Zero(t, allocs)

			// Verify metrics were still recorded accurately with configured attributes.
			expectedAttrs := tc.attrs
			if expectedAttrs.Len() == 0 {
				expectedAttrs = *attribute.EmptySet()
			}
			var rm metricdata.ResourceMetrics
			require.NoError(t, rdr.Collect(context.Background(), &rm))
			var sawCount, sawQueued bool
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					switch m.Name {
					case "elasticsearch.events.count":
						sum := m.Data.(metricdata.Sum[int64])
						require.Len(t, sum.DataPoints, 1)
						assert.True(t, expectedAttrs.Equals(&sum.DataPoints[0].Attributes))
						assert.GreaterOrEqual(t, sum.DataPoints[0].Value, warmupDocs+50)
						sawCount = true
					case "elasticsearch.events.queued":
						sum := m.Data.(metricdata.Sum[int64])
						require.Len(t, sum.DataPoints, 1)
						assert.True(t, expectedAttrs.Equals(&sum.DataPoints[0].Attributes))
						assert.Positive(t, sum.DataPoints[0].Value)
						sawQueued = true
					}
				}
			}
			assert.True(t, sawCount)
			assert.True(t, sawQueued)
		})
	}
}

func TestAppenderDroppedDocumentsOnClose(t *testing.T) {
	srvctx, cancelSrv := context.WithCancel(context.Background())
	defer cancelSrv()
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-srvctx.Done():
		case <-r.Context().Done():
		}
	})

	core, logs := observer.New(zapcore.WarnLevel)
	rdr := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	const maxRequests = 1
	indexer, err := docappender.New(client, docappender.Config{
		FlushBytes:         1,
		MaxRequests:        maxRequests,
		DocumentBufferSize: 100,
		Scaling:            docappender.ScalingConfig{Disabled: true},
		Logger:             zap.New(core),
		MeterProvider:      mp,
	})
	require.NoError(t, err)

	// Occupy the single in-flight bulk request, plus the item that the active
	// indexer pulled and is blocked on getting a bulk indexer for.
	total := 0
	for range maxRequests + 1 {
		addMinimalDoc(t, indexer, "logs-foo-testing")
		total++
	}
	// Queue many more documents, in several batches.
	tracker := newBodyTracker()
	const queuedBatches, docsPerBatch = 5, 10
	var id int
	for range queuedBatches {
		w := indexer.NewBatchWriter()
		for range docsPerBatch {
			require.NoError(t, w.Add(context.Background(), "logs-foo-testing", tracker.body(id)))
			id++
			total++
		}
		require.NoError(t, w.Flush(context.Background()))
		w.Close()
	}

	// Close with an expired context: pending bulk requests are cancelled, and
	// the queued documents cannot be indexed.
	closeCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = indexer.Close(closeCtx)

	// No document is left in the queue, whether it was in a cancelled bulk
	// request or dropped as no bulk indexer was available. Documents of a
	// cancelled bulk request, and dropped documents, are counted as timed out.
	var rm metricdata.ResourceMetrics
	require.NoError(t, rdr.Collect(context.Background(), &rm))
	var timedOut, queued int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case "elasticsearch.events.processed":
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					if status, _ := dp.Attributes.Value("status"); status.AsString() == "Timeout" {
						timedOut += dp.Value
					}
				}
			case "elasticsearch.events.queued":
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					queued += dp.Value
				}
			}
		}
	}
	assert.LessOrEqual(t, timedOut, int64(total))
	assert.Zero(t, queued)

	// No document is written more than once. Whether any is dropped instead
	// depends on whether the cancelled bulk request returns its bulk indexer
	// before the queue is drained.
	for id := range queuedBatches * docsPerBatch {
		assert.LessOrEqual(t, tracker.timesWritten(id), 1, "document %d", id)
	}

	// Dropping documents must not log per document: at most one log.
	assert.LessOrEqual(t, len(logs.FilterMessageSnippet("dropped documents").All()), 1)
}

// newBatchTestAppender returns an Appender that accepts every document, and a
// counter of the documents received by the mock Elasticsearch.
func newBatchTestAppender(t *testing.T, cfg docappender.Config) (*docappender.Appender, *atomic.Int64) {
	t.Helper()
	var totalDocs atomic.Int64
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		var n int64
		var jsonw fastjson.Writer
		jsonw.RawString(`{"items":[`)
		scanner := bufio.NewScanner(r.Body)
		for scanner.Scan() {
			require.True(t, scanner.Scan())
			if n > 0 {
				jsonw.RawByte(',')
			}
			jsonw.RawString(`{"create":{"status":201}}`)
			n++
		}
		jsonw.RawString(`]}`)
		totalDocs.Add(n)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(jsonw.Bytes())
	})
	cfg.CompressionLevel = gzip.NoCompression
	cfg.FlushInterval = time.Hour
	cfg.Scaling = docappender.ScalingConfig{Disabled: true}
	appender, err := docappender.New(client, cfg)
	require.NoError(t, err)
	return appender, &totalDocs
}

// bodyTracker records how often each document body is written.
type bodyTracker struct {
	mu      sync.Mutex
	written map[int]int
}

func newBodyTracker() *bodyTracker {
	return &bodyTracker{written: make(map[int]int)}
}

// body returns the body of the document with the given id.
func (tr *bodyTracker) body(id int) trackedBody { return trackedBody{tracker: tr, id: id} }

// timesWritten returns how many times the document with the given id was
// written.
func (tr *bodyTracker) timesWritten(id int) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.written[id]
}

type trackedBody struct {
	tracker *bodyTracker
	id      int
}

func (b trackedBody) WriteTo(w io.Writer) (int64, error) {
	b.tracker.mu.Lock()
	b.tracker.written[b.id]++
	b.tracker.mu.Unlock()
	n, err := w.Write([]byte(`{}`))
	return int64(n), err
}

func TestBatchWriter(t *testing.T) {
	appender, totalDocs := newBatchTestAppender(t, docappender.Config{FlushBytes: 512})
	ctx := context.Background()
	add := func(w *docappender.BatchWriter, n int) {
		for range n {
			require.NoError(t, w.Add(ctx, "logs-foo-testing", staticBody(`{}`)))
		}
	}

	// More documents than fit in one batch are enqueued as the batches fill up,
	// and the writer can be reused after Flush.
	w := appender.NewBatchWriter()
	add(w, 600)
	require.NoError(t, w.Flush(ctx))
	add(w, 3)
	require.NoError(t, w.Flush(ctx))
	require.NoError(t, w.Flush(ctx), "nothing to flush")
	w.Close()

	require.NoError(t, appender.Close(ctx))
	assert.Equal(t, int64(603), totalDocs.Load(), "Close does not discard enqueued documents")
}

func TestAppenderAddRejectedDocuments(t *testing.T) {
	appender, totalDocs := newBatchTestAppender(t, docappender.Config{})

	assert.Error(t, appender.Add(context.Background(), "", staticBody(`{}`)))
	assert.Error(t, appender.Add(context.Background(), "logs-foo-testing", nil))
	require.NoError(t, appender.Add(context.Background(), "logs-foo-testing", staticBody(`{}`)))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, appender.Add(ctx, "logs-foo-testing", staticBody(`{}`)), context.Canceled)
	require.NoError(t, appender.Close(context.Background()))
	assert.ErrorIs(t, appender.Add(context.Background(), "logs-foo-testing", staticBody(`{}`)), docappender.ErrClosed)
	assert.Equal(t, int64(1), totalDocs.Load(), "only the accepted document is written")
}

func TestBatchWriterValidation(t *testing.T) {
	appender, _ := newBatchTestAppender(t, docappender.Config{})
	defer func() { _ = appender.Close(context.Background()) }()
	w := appender.NewBatchWriter()
	defer w.Close()
	ctx := context.Background()

	assert.Error(t, w.Add(ctx, "", staticBody(`{}`)))
	assert.Error(t, w.Add(ctx, "logs-foo-testing", nil))
}

func TestBatchWriterFlushErrorKeepsDocuments(t *testing.T) {
	appender, totalDocs := newBatchTestAppender(t, docappender.Config{})
	newWriter := func() *docappender.BatchWriter {
		w := appender.NewBatchWriter()
		for range 3 {
			require.NoError(t, w.Add(context.Background(), "logs-foo-testing", staticBody(`{}`)))
		}
		return w
	}

	// A done context does not enqueue the documents, and keeps them in the
	// writer, which can retry.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := newWriter()
	assert.ErrorIs(t, w.Flush(ctx), context.Canceled)
	require.NoError(t, w.Flush(context.Background()))
	w.Close()

	require.NoError(t, appender.Close(context.Background()))
	assert.Equal(t, int64(3), totalDocs.Load())

	// A closed Appender does not enqueue them either, and Close discards them.
	w = newWriter()
	assert.ErrorIs(t, w.Flush(context.Background()), docappender.ErrClosed)
	w.Close()
	w.Close() // Closing again does nothing.
	assert.Equal(t, int64(3), totalDocs.Load())
}

func TestBatchWriterBufferLimitAndCloseInterrupt(t *testing.T) {
	srvctx, cancelSrv := context.WithCancel(context.Background())
	defer cancelSrv()
	client := docappendertest.NewMockElasticsearchClient(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-srvctx.Done():
		case <-r.Context().Done():
		}
	})

	rdr := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(ik sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.CumulativeTemporality
		},
	))

	const docBufferSize = 20
	const maxRequests = 1
	indexer, err := docappender.New(client, docappender.Config{
		MeterProvider:      sdkmetric.NewMeterProvider(sdkmetric.WithReader(rdr)),
		FlushBytes:         1,
		MaxRequests:        maxRequests,
		DocumentBufferSize: docBufferSize,
		Scaling:            docappender.ScalingConfig{Disabled: true},
	})
	require.NoError(t, err)
	defer func() { _ = indexer.Close(context.Background()) }()

	// Occupy the single in-flight bulk request plus the one item pulled by
	// runActiveIndexer while blocked on pool.Get.
	for range maxRequests + 1 {
		addMinimalDoc(t, indexer, "logs-foo-testing")
	}

	ctx := context.Background()
	add := func(w *docappender.BatchWriter, n int) error {
		for range n {
			if err := w.Add(ctx, "logs-foo-testing", staticBody(`{}`)); err != nil {
				return err
			}
		}
		return nil
	}

	// Fill the exact DocumentBufferSize using two flushed writers.
	for range 2 {
		w := indexer.NewBatchWriter()
		require.NoError(t, add(w, docBufferSize/2))
		require.NoError(t, w.Flush(ctx))
	}

	// The next Flush must block, as DocumentBufferSize documents are already
	// queued.
	blockedAdds := func() int64 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, rdr.Collect(context.Background(), &rm))
		var blocked int64
		for _, m := range rm.ScopeMetrics[0].Metrics {
			if m.Name == "docappender.blocked.add" {
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					blocked += dp.Value
				}
			}
		}
		return blocked
	}
	blockedBefore := blockedAdds()
	w := indexer.NewBatchWriter()
	require.NoError(t, add(w, docBufferSize/2))
	errc := make(chan error, 1)
	go func() { errc <- w.Flush(ctx) }()
	select {
	case err := <-errc:
		t.Fatalf("Flush returned unexpectedly: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	// The blocked Flush counts as one blocked call.
	assert.Equal(t, blockedBefore+1, blockedAdds())

	// Closing the Appender must interrupt the blocked Flush with ErrClosed.
	closeCtx, cancelClose := context.WithCancel(context.Background())
	cancelClose()
	_ = indexer.Close(closeCtx)
	select {
	case err := <-errc:
		assert.ErrorIs(t, err, docappender.ErrClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blocked Flush to unblock on Close")
	}
	w.Close()
}

func TestBatchWriterAllocs(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping allocation test in short mode")
	}
	appender, _ := newBatchTestAppender(t, docappender.Config{
		FlushBytes:         4 << 20, // no flush while measuring
		DocumentBufferSize: 1024,
		MaxRequests:        1,
	})
	defer func() { _ = appender.Close(context.Background()) }()
	body := &countingStaticBody{payload: []byte(`{}`)}
	const index = "logs-generic.otel-default"
	ctx := context.Background()

	// request adds n documents with a new writer, and returns n.
	request := func(n int) int64 {
		w := appender.NewBatchWriter()
		defer w.Close()
		for range n {
			if err := w.Add(ctx, index, body); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		return int64(n)
	}
	// Warm up the pools and metric maps, with requests that span batches.
	var enqueued int64
	for range 50 {
		enqueued += request(300)
	}
	require.Eventually(t, func() bool {
		return body.written.Load() >= enqueued
	}, 10*time.Second, time.Millisecond)

	// Only the writer is allocated, not storage. The storage returns to the
	// pool when the Appender has processed the batch, so wait for it, to
	// measure the steady state rather than a lagging consumer. The average
	// over many runs tolerates the items sync.Pool drops at random under the
	// race detector.
	written := body.written.Load()
	allocs := testing.AllocsPerRun(50, func() {
		written += request(10)
		for body.written.Load() < written {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(time.Millisecond)
	})
	assert.LessOrEqual(t, allocs, 1.0)
}

func TestAppenderAddRacingClose(t *testing.T) {
	// Documents added while the Appender is closing are either accepted, and
	// then written exactly once, or rejected with ErrClosed, and then never
	// written. None is stranded in the queue.
	for _, useWriter := range []bool{false, true} {
		t.Run(fmt.Sprintf("BatchWriter=%v", useWriter), func(t *testing.T) {
			for range 50 {
				racingCloseIteration(t, useWriter)
			}
		})
	}
}

func racingCloseIteration(t *testing.T, useWriter bool) {
	appender, totalDocs := newBatchTestAppender(t, docappender.Config{DocumentBufferSize: 1 << 16})
	tracker := newBodyTracker()
	var nextID atomic.Int64
	type result struct {
		id    int
		added bool
	}
	var mu sync.Mutex
	var results []result
	record := func(id int, err error) {
		if err != nil {
			require.ErrorIs(t, err, docappender.ErrClosed)
		}
		mu.Lock()
		results = append(results, result{id: id, added: err == nil})
		mu.Unlock()
	}

	// Producers stop by themselves, so that the test does not depend on how
	// long Close takes, and use a bounded amount of memory.
	const docsPerProducer = 500
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			if useWriter {
				// Each flushed batch holds several documents, and a failed
				// flush rejects the whole pending batch.
				for range docsPerProducer / 4 {
					w := appender.NewBatchWriter()
					var ids []int
					var err error
					for range 4 {
						id := int(nextID.Add(1))
						ids = append(ids, id)
						if err = w.Add(ctx, "logs-foo-testing", tracker.body(id)); err != nil {
							break
						}
					}
					if err == nil {
						err = w.Flush(ctx)
					}
					w.Close()
					for _, id := range ids {
						record(id, err)
					}
					if err != nil {
						return
					}
				}
				return
			}
			for range docsPerProducer {
				id := int(nextID.Add(1))
				err := appender.Add(ctx, "logs-foo-testing", tracker.body(id))
				record(id, err)
				if err != nil {
					return
				}
			}
		}()
	}
	time.Sleep(time.Duration(rand.IntN(500)) * time.Microsecond)
	require.NoError(t, appender.Close(context.Background()))
	wg.Wait()

	var added int64
	for _, r := range results {
		if r.added {
			added++
			assert.Equal(t, 1, tracker.timesWritten(r.id), "accepted document %d must be written once", r.id)
		} else {
			assert.Zero(t, tracker.timesWritten(r.id), "rejected document %d must not be written", r.id)
		}
	}
	assert.Equal(t, added, totalDocs.Load(), "every accepted document reaches Elasticsearch")
}

func TestBatchWriterAddAfterFailedFlush(t *testing.T) {
	// A writer whose full batch failed to enqueue must neither grow past
	// DocumentBufferSize, which could never be enqueued, nor lose documents.
	const docBufferSize = 4
	appender, totalDocs := newBatchTestAppender(t, docappender.Config{DocumentBufferSize: docBufferSize})
	w := appender.NewBatchWriter()
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range docBufferSize {
		require.NoError(t, w.Add(ctx, "logs-foo-testing", staticBody(`{}`)))
	}

	canceled, cancelNow := context.WithCancel(ctx)
	cancelNow()
	assert.ErrorIs(t, w.Add(canceled, "logs-foo-testing", staticBody(`{}`)), context.Canceled)

	require.NoError(t, w.Add(ctx, "logs-foo-testing", staticBody(`{}`)))
	require.NoError(t, w.Flush(ctx))
	require.NoError(t, appender.Close(ctx))
	assert.Equal(t, int64(docBufferSize+1), totalDocs.Load())
}
