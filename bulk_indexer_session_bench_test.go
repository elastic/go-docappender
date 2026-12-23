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
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/klauspost/compress/gzip"

	"github.com/elastic/go-docappender/v2"
)

type sessionBenchClient struct{ response []byte }

func (c sessionBenchClient) Perform(req *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, req.Body)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(c.response))}, nil
}

// rawDoc writes a prebuilt document with a single Write, as the exporter's
// encoders do, without the per-call string-to-bytes copy of strings.Reader.
type rawDoc []byte

func (d rawDoc) WriteTo(w io.Writer) (int64, error) {
	n, err := w.Write(d)
	return int64(n), err
}

// BenchmarkBulkIndexerSession creates a new BulkIndexer per bulk request,
// like the Elasticsearch exporter's StartSession: NewBulkIndexer, Add, Flush.
func BenchmarkBulkIndexerSession(b *testing.B) {
	doc := rawDoc(`{"@timestamp":"2026-01-01T00:00:00Z","message":"` + strings.Repeat("log line ", 20) +
		`","service.name":"checkout","host.name":"node-1","log.level":"info"}`)
	var body io.WriterTo = doc
	for _, docs := range []int{10, 160, 2000} {
		resp := `{"items":[` + strings.Repeat(`{"create":{"status":201}},`, docs-1) + `{"create":{"status":201}}]}`
		cfg := docappender.BulkIndexerConfig{
			Client:           sessionBenchClient{response: []byte(resp)},
			CompressionLevel: gzip.BestSpeed,
		}
		session := func(tb testing.TB) {
			bi, err := docappender.NewBulkIndexer(cfg)
			if err != nil {
				tb.Fatal(err)
			}
			for range docs {
				if err := bi.Add(docappender.BulkIndexerItem{Index: "logs-test", Body: body}); err != nil {
					tb.Fatal(err)
				}
			}
			if _, err = bi.Flush(tb.Context()); err != nil {
				tb.Fatal(err)
			}
		}
		b.Run(fmt.Sprintf("docs=%d", docs), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				session(b)
			}
		})
		b.Run(fmt.Sprintf("docs=%d/parallel", docs), func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					session(b)
				}
			})
		})
	}
}
