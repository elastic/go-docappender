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
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

func TestFailureRateWindow(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	t.Run("empty returns zero", func(t *testing.T) {
		var w failureRateWindow
		assert.Equal(t, 0.0, w.rate(t0))
	})

	t.Run("early 429 burst expires after window", func(t *testing.T) {
		var w failureRateWindow
		w.record(t0, 100, 100)
		assert.Equal(t, 1.0, w.rate(t0))
		assert.Equal(t, 1.0, w.rate(t0.Add(59*time.Second)))

		// Once the 60s window elapses, the old 429 burst ages out without
		// needing 100x new documents to dilute it.
		assert.Equal(t, 0.0, w.rate(t0.Add(60*time.Second)))

		w.record(t0.Add(60*time.Second), 10, 0)
		assert.Equal(t, 0.0, w.rate(t0.Add(60*time.Second)))
	})

	t.Run("fresh 429 storm is not masked by historical volume", func(t *testing.T) {
		var w failureRateWindow
		// Simulate an hour of high-volume, error-free indexing (36M docs).
		for sec := 0; sec < 3600; sec++ {
			w.record(t0.Add(time.Duration(sec)*time.Second), 10_000, 0)
		}
		assert.Equal(t, 0.0, w.rate(t0.Add(3599*time.Second)))

		// After the previous window ages out, a small 429 storm immediately
		// reflects its true recent failure rate instead of being diluted by 36M.
		stormTime := t0.Add(3660 * time.Second)
		w.record(stormTime, 100, 10)
		assert.InDelta(t, 0.10, w.rate(stormTime), 1e-9)
	})

	t.Run("partial sliding window rolls smoothly", func(t *testing.T) {
		var w failureRateWindow
		w.record(t0, 100, 50)
		w.record(t0.Add(30*time.Second), 100, 0)

		assert.InDelta(t, 0.25, w.rate(t0.Add(30*time.Second)), 1e-9)
		assert.InDelta(t, 0.25, w.rate(t0.Add(59*time.Second)), 1e-9)

		// At t0+60s, the t0 bucket expires while the t0+30s bucket remains.
		assert.Equal(t, 0.0, w.rate(t0.Add(60*time.Second)))
	})

	t.Run("stale record does not overwrite newer bucket", func(t *testing.T) {
		var w failureRateWindow
		w.record(t0, 10, 0)
		w.record(t0.Add(60*time.Second), 100, 0)
		// Delayed record from slot 0 maps to the same index as slot 60.
		w.record(t0, 50, 50)
		// Record predating origin is also ignored.
		w.record(t0.Add(-time.Second), 50, 50)
		assert.Equal(t, 0.0, w.rate(t0.Add(60*time.Second)))
	})
}

func TestAppenderFailureRateWindowScaling(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	a := &Appender{
		config: Config{
			Logger: zap.NewNop(),
			Scaling: ScalingConfig{
				ActiveRatio: 1,
				ScaleUp: ScaleActionConfig{
					Threshold: 5,
					CoolDown:  time.Second,
				},
				ScaleDown: ScaleActionConfig{
					Threshold: 100,
					CoolDown:  time.Second,
				},
			},
		},
	}
	a.scalingInfo.Store(scalingInfo{activeIndexers: 2, lastAction: t0})

	// Historical volume from an hour ago must not prevent 429 scale-down now.
	a.failureRate.record(t0, 10_000_000, 0)
	stormTime := t0.Add(time.Hour)
	a.failureRate.record(stormTime, 100, 5) // 5% recent 429 rate

	var timedFlush uint
	scaledDown := a.maybeScaleDown(stormTime, a.scalingInformation(), &timedFlush)
	assert.True(t, scaledDown, "expected scale-down on recent 5% 429 rate")
	assert.Equal(t, int64(1), a.IndexersActive())

	// While the 429 storm is still in the window, scale-up is blocked.
	fullFlush := uint(5)
	scaledUp := a.maybeScaleUp(stormTime.Add(2*time.Second), a.scalingInformation(), &fullFlush)
	assert.False(t, scaledUp, "expected scale-up to be blocked during 429 window")

	// Once the 429 window expires (60s later), scale-up is unblocked without
	// requiring 100x new documents to dilute the earlier 429s.
	afterWindow := stormTime.Add(60 * time.Second)
	a.failureRate.record(afterWindow, 10, 0)
	fullFlush = 5
	// Ensure activeLimit() > 1 for scale-up check.
	setGOMAXPROCSForInternalTest(t, 4)
	scaledUp = a.maybeScaleUp(afterWindow, a.scalingInformation(), &fullFlush)
	assert.True(t, scaledUp, "expected scale-up to succeed after 429 window expired")
	assert.Equal(t, int64(2), a.IndexersActive())
}

func setGOMAXPROCSForInternalTest(t *testing.T, n int) {
	t.Helper()
	old := runtime.GOMAXPROCS(n)
	t.Cleanup(func() {
		runtime.GOMAXPROCS(old)
	})
}
