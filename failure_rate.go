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
	"sync"
	"time"
)

const (
	// failureRateBuckets and failureRateBucketDuration define a 60-second
	// sliding window with 1-second resolution for tracking 429 failure rates.
	failureRateBuckets        = 60
	failureRateBucketDuration = time.Second
)

type failureRateBucket struct {
	slot    int64
	total   int64
	tooMany int64
}

// failureRateWindow tracks the 429 response rate over a sliding time window
// using fixed-size ring buffer buckets. The zero value is ready for use.
type failureRateWindow struct {
	mu      sync.Mutex
	origin  time.Time
	buckets [failureRateBuckets]failureRateBucket
}

func (w *failureRateWindow) slotLocked(now time.Time) (int64, bool) {
	if w.origin.IsZero() {
		w.origin = now
	}
	d := now.Sub(w.origin)
	if d < 0 {
		return 0, false
	}
	return int64(d / failureRateBucketDuration), true
}

// record adds a completed flush's document counts to the bucket for now.
func (w *failureRateWindow) record(now time.Time, total, tooMany int64) {
	if total <= 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	s, ok := w.slotLocked(now)
	if !ok {
		return
	}
	b := &w.buckets[s%failureRateBuckets]
	if b.slot > s {
		return
	}
	if b.slot != s {
		*b = failureRateBucket{slot: s}
	}
	b.total += total
	b.tooMany += tooMany
}

// rate returns the ratio of 429 responses to total flushed documents within
// the sliding window ending at now. Returns 0 when no documents have been
// recorded within the window.
func (w *failureRateWindow) rate(now time.Time) float64 {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.origin.IsZero() {
		return 0
	}
	s, ok := w.slotLocked(now)
	if !ok {
		return 0
	}
	var total, tooMany int64
	for i := range w.buckets {
		b := &w.buckets[i]
		if b.total > 0 && b.slot <= s && s-b.slot < failureRateBuckets {
			total += b.total
			tooMany += b.tooMany
		}
	}
	if total == 0 {
		return 0
	}
	return float64(tooMany) / float64(total)
}
