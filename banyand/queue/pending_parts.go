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

package queue

import (
	"context"
	"errors"
	"fmt"

	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
)

// SwitchPart returns the context of the part info describes, the one chunked sync receiver step
// shared by the cluster receiver and the in-process relay. A frame continuing the open part cur
// returns cur, telling its handler about a new part type when the type changes; a frame starting
// another part finishes cur into pending (see PendingParts.Finish) and creates the new part's
// handler. On an error the returned context is the one to close: cur when it could not be
// finished, the new one when its handler could not be created.
func SwitchPart(ctx context.Context, cur *ChunkedSyncPartContext, pending *PendingParts, md *clusterv1.SyncMetadata,
	info *clusterv1.PartInfo, handler ChunkedSyncHandler,
) (*ChunkedSyncPartContext, error) {
	if cur != nil && cur.ID == info.GetId() {
		if cur.PartType == info.GetPartType() {
			return cur, nil
		}
		FillPartContext(cur, info)
		if err := cur.Handler.NewPartType(cur); err != nil {
			return cur, fmt.Errorf("failed to new part type: %w", err)
		}
		return cur, nil
	}
	if err := pending.Finish(cur); err != nil {
		return cur, err
	}
	next := &ChunkedSyncPartContext{
		Context: ctx,
		ID:      info.GetId(),
		Group:   md.GetGroup(),
		ShardID: md.GetShardId(),
	}
	FillPartContext(next, info)
	h, err := handler.CreatePartHandler(next)
	if err != nil {
		return next, fmt.Errorf("failed to create part handler: %w", err)
	}
	next.Handler = h
	return next, nil
}

// FinishPart finishes the part c holds, if any, and drops its handler.
func FinishPart(c *ChunkedSyncPartContext) error {
	if c == nil || c.Handler == nil {
		return nil
	}
	if err := c.Handler.FinishSync(); err != nil {
		return fmt.Errorf("failed to complete part %d: %w", c.ID, err)
	}
	c.Handler = nil
	return nil
}

// PartSealer is a PartHandler whose part can be completed on disk without being introduced.
// A chunked sync session seals every part it finishes before the sender's completion arrives,
// so a session that fails midway leaves none of its parts in the receiver: the sender resends
// every part of a failed session, and parts introduced before the failure would be stored twice.
type PartSealer interface {
	// SealSync writes what remains of the part, as FinishSync does, without introducing it.
	// FinishSync of a sealed part only introduces it; Close of a sealed part removes it.
	SealSync() error
}

// PendingParts holds the parts of a chunked sync session that are sealed but not introduced
// yet. A nil PendingParts finishes every part at once.
type PendingParts struct {
	sealed []*ChunkedSyncPartContext
}

// Finish finishes the part c holds, if any, and drops it from c. A part whose handler is a
// PartSealer is sealed and kept until Commit or Discard; any other part is finished at once.
func (p *PendingParts) Finish(c *ChunkedSyncPartContext) error {
	if c == nil || c.Handler == nil {
		return nil
	}
	sealer, ok := c.Handler.(PartSealer)
	if p == nil || !ok {
		return FinishPart(c)
	}
	if err := sealer.SealSync(); err != nil {
		return fmt.Errorf("failed to seal part %d: %w", c.ID, err)
	}
	held := *c
	p.sealed = append(p.sealed, &held)
	c.Handler = nil
	return nil
}

// Commit completes the session: it finishes the open part c into p, then introduces every part p
// holds in the order they were finished.
//
// When c cannot be sealed, Commit returns the error at once and introduces nothing: c and every
// part p holds are left for the caller to Discard. When a held part cannot be introduced, the
// parts before it stay introduced, that part and every part after it are discarded, and the
// error is returned.
func (p *PendingParts) Commit(c *ChunkedSyncPartContext) error {
	if err := p.Finish(c); err != nil {
		return err
	}
	if p == nil {
		return nil
	}
	sealed := p.sealed
	p.sealed = nil
	for i, held := range sealed {
		if err := FinishPart(held); err != nil {
			return errors.Join(err, discard(sealed[i:]))
		}
	}
	return nil
}

// Discard abandons the session: it closes the open part c, if any, and removes every part p
// holds, so none of them is introduced. It is the counterpart of Commit, and every path that
// ends a session without its completion calls it once with the session's open part. It
// returns the errors the parts reported while closing.
func (p *PendingParts) Discard(c *ChunkedSyncPartContext) error {
	var openErr error
	if c != nil {
		if err := c.Close(); err != nil {
			openErr = fmt.Errorf("failed to close the open part %d: %w", c.ID, err)
		}
	}
	if p == nil {
		return openErr
	}
	sealed := p.sealed
	p.sealed = nil
	return errors.Join(openErr, discard(sealed))
}

func discard(parts []*ChunkedSyncPartContext) error {
	var firstErr error
	for _, held := range parts {
		if err := held.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("failed to discard part %d: %w", held.ID, err)
		}
	}
	return firstErr
}

// FillPartContext copies the description of a part from the sync protocol into c.
func FillPartContext(c *ChunkedSyncPartContext, info *clusterv1.PartInfo) {
	c.CompressedSizeBytes = info.GetCompressedSizeBytes()
	c.UncompressedSizeBytes = info.GetUncompressedSizeBytes()
	c.TotalCount = info.GetTotalCount()
	c.BlocksCount = info.GetBlocksCount()
	c.MinTimestamp = info.GetMinTimestamp()
	c.MaxTimestamp = info.GetMaxTimestamp()
	c.MinKey = info.GetMinKey()
	c.MaxKey = info.GetMaxKey()
	c.PartType = info.GetPartType()
}
