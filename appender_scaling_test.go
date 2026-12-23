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

func TestMaybeScaleUpPreservesFullFlush(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(oldProcs) })

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	newTestAppender := func() *Appender {
		a := &Appender{
			config: Config{
				Logger: zap.NewNop(),
				Scaling: ScalingConfig{
					ActiveRatio: 1,
					ScaleUp: ScaleActionConfig{
						Threshold: 60,
						CoolDown:  time.Minute,
					},
				},
			},
		}
		a.docsAdded.Store(1000)
		a.scalingInfo.Store(scalingInfo{
			lastAction:     t0,
			activeIndexers: 1,
		})
		return a
	}

	t.Run("during cooldown", func(t *testing.T) {
		a := newTestAppender()
		fullFlush := uint(60)

		// Reaching threshold while within cooldown must not scale up or clear fullFlush.
		scaled := a.maybeScaleUp(t0.Add(30*time.Second), a.scalingInformation(), &fullFlush)
		assert.False(t, scaled)
		assert.Equal(t, uint(60), fullFlush)
		assert.Equal(t, int64(1), a.IndexersActive())

		// Once cooldown elapses, the next call scales up immediately and resets fullFlush.
		scaled = a.maybeScaleUp(t0.Add(time.Minute), a.scalingInformation(), &fullFlush)
		assert.True(t, scaled)
		assert.Equal(t, uint(0), fullFlush)
		assert.Equal(t, int64(2), a.IndexersActive())
	})

	t.Run("during elevated 429 rate", func(t *testing.T) {
		a := newTestAppender()
		a.tooManyRequests.Store(20) // 2% 429 rate
		fullFlush := uint(60)

		// Elevated 429 rate blocks scale-up without discarding accumulated fullFlush.
		scaled := a.maybeScaleUp(t0.Add(time.Minute), a.scalingInformation(), &fullFlush)
		assert.False(t, scaled)
		assert.Equal(t, uint(60), fullFlush)
		assert.Equal(t, int64(1), a.IndexersActive())

		// Once 429 rate drops below 1%, scale-up proceeds immediately.
		a.docsAdded.Store(3000) // 20/3000 < 0.01
		scaled = a.maybeScaleUp(t0.Add(time.Minute), a.scalingInformation(), &fullFlush)
		assert.True(t, scaled)
		assert.Equal(t, uint(0), fullFlush)
		assert.Equal(t, int64(2), a.IndexersActive())
	})
}
