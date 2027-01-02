// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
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

package storage

import (
	"context"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

var (
	creationGap           = time.Hour
	newSegmentTimeGap     = creationGap.Nanoseconds()
	timeEventSnapDuration = (10 * time.Minute).Nanoseconds()
)

func (d *database[T, O]) Tick(ts int64) {
	if ts <= 0 {
		return
	}
	if (ts - timeEventSnapDuration) < d.latestTickTime.Load() {
		return
	}
	d.latestTickTime.Store(ts)
	select {
	case d.tsEventCh <- ts:
	default:
	}
}

func (d *database[T, O]) startRotationTask(ctx context.Context) error {
	options := d.segmentController.getOptions()
	var rt *retentionTask[T, O]
	if !d.disableRetention {
		rt = newRetentionTask(d)
	}
	run.GoOrDie(ctx, "storage-rotation", d.logger, func(taskCtx context.Context) {
		var idleCheckTicker *time.Ticker
		var idleCheckC <-chan time.Time

		// Only create the ticker if idleTimeout is at least 1 second.
		// When disabled, idle segments are never reclaimed and their
		// native index owners accumulate across rotations.
		if d.segmentController.idleTimeout >= time.Second {
			idleCheckTicker = time.NewTicker(10 * time.Minute)
			idleCheckC = idleCheckTicker.C
			d.logger.Info().
				Stringer("idle_timeout", d.segmentController.idleTimeout).
				Msg("idle segment reclaimer enabled")
			defer func() {
				if idleCheckTicker != nil {
					idleCheckTicker.Stop()
				}
			}()
		} else {
			d.logger.Warn().
				Stringer("idle_timeout", d.segmentController.idleTimeout).
				Msg("idle segment reclaimer disabled (idle_timeout < 1s); native index owners will not be released on segment rotation")
		}

		for {
			select {
			case ts, ok := <-d.tsEventCh:
				if !ok {
					d.logger.Debug().Msg("tsEventCh closed")
					return
				}
				func(ts int64) {
					d.rotationProcessOn.Store(true)
					defer d.rotationProcessOn.Store(false)
					t := time.Unix(0, ts)
					if rt != nil {
						rt.run(taskCtx, t, d.logger)
					}
					func() {
						// Do not reopen idle-closed segments: this scan only resets the cache of open
						// ones and reads the latest segment's end. Reopening here undid the idle
						// reclaimer every tick (lastAccessed stays stale) and held the controller lock
						// across the reopen I/O, stalling writers. Take no references either: a
						// segment unpinned at snapshot time could be acquired by a reader before the
						// release, and the release would then drop that reader's reference.
						// resetIndex locks the segment itself and skips closed ones.
						ss := d.segmentController.copySegments()
						if len(ss) == 0 {
							return
						}
						for i := range ss {
							if ss[i].End.UnixNano() < ts {
								ss[i].resetIndex()
							}
						}
						latest := ss[len(ss)-1]
						gap := latest.End.UnixNano() - ts
						// gap <=0 means the event is from the future
						// the segment will be created by a written event directly
						if gap <= 0 || gap > newSegmentTimeGap || d.disableRotation {
							return
						}
						d.incTotalRotationStarted(1)
						defer d.incTotalRotationFinished(1)
						// Adding hours to the event can skip the short bucket after a clock change.
						// A persisted end may carry only a numeric offset, so restore the local zone.
						start := latest.End.In(t.Location())
						if options.SegmentInterval.Unit != HOUR {
							start = options.SegmentInterval.NextTime(t)
						}
						d.logger.Info().Time("segment_start", start).Time("event_time", t).Msg("create new segment")
						_, err := d.segmentController.create(taskCtx, start)
						if err != nil {
							d.logger.Error().Err(err).Msgf("failed to create new segment.")
							d.incTotalRotationErr(1)
						}
					}()
				}(ts)
			case <-idleCheckC:
				func() {
					d.logger.Debug().Msg("checking for idle segments")
					closedCount := d.segmentController.closeIdleSegments()
					if closedCount > 0 {
						d.logger.Info().Int("count", closedCount).Msg("closed idle segments")
					}
				}()
			}
		}
	})
	if rt == nil {
		return nil
	}
	return d.scheduler.Register(ctx, "retention", rt.option, rt.expr, rt.run)
}

type retentionTask[T TSTable, O any] struct {
	database *database[T, O]
	running  chan struct{}
	expr     string
	option   cron.ParseOption
}

func newRetentionTask[T TSTable, O any](database *database[T, O]) *retentionTask[T, O] {
	return &retentionTask[T, O]{
		database: database,
		option:   cron.Minute | cron.Hour,
		// Remove data which is
		expr:    "5 0",
		running: make(chan struct{}, 1),
	}
}

func (rc *retentionTask[T, O]) run(ctx context.Context, now time.Time, l *logger.Logger) bool {
	// Use the new retention gate for exclusivity with forced cleanup
	select {
	case rc.database.retentionGate <- struct{}{}:
		defer func() { <-rc.database.retentionGate }()
	default:
		l.Debug().Msg("retention gate busy, skipping retention run")
		return true
	}

	// Original running check for compatibility
	select {
	case rc.running <- struct{}{}:
	default:
		return true
	}
	defer func() {
		<-rc.running
	}()

	rc.database.incTotalRetentionStarted(1)
	defer rc.database.incTotalRetentionFinished(1)
	// Read the TTL on every run: a group update can change it while the database is open.
	deadline := now.Add(-rc.database.segmentController.getTTL().estimatedDuration())
	start := time.Now()
	hasData, err := rc.database.segmentController.remove(ctx, deadline)
	if hasData {
		rc.database.incTotalRetentionHasData(1)
		rc.database.incTotalRetentionHasDataLatency(time.Since(start).Seconds())
	}
	if err != nil {
		l.Error().Err(err)
		rc.database.incTotalRetentionErr(1)
	}
	return true
}
