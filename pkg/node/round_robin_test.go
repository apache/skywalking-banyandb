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

package node

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
)

func TestPickEmptySelector(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	setupGroup(selector)
	_, err := selector.Pick("group1", "", 0, 0)
	assert.Error(t, err)
}

func TestPickUnknownGroup(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	_, err := selector.Pick("group1", "", 0, 0)
	assert.Error(t, err)
	setupGroup(selector)
	_, err = selector.Pick("group1", "", 100, 0)
	assert.Error(t, err)
}

func TestPickSingleSelection(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	setupGroup(selector)
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	node, err := selector.Pick("group1", "", 0, 0)
	assert.NoError(t, err)
	assert.Equal(t, "node1", node)
}

func TestPickMultipleSelections(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	setupGroup(selector)
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})

	_, err := selector.Pick("group1", "", 1, 0)
	assert.NoError(t, err)
	node1, err := selector.Pick("group1", "", 0, 0)
	assert.NoError(t, err)
	node2, err := selector.Pick("group1", "", 1, 0)
	assert.NoError(t, err)
	assert.NotEqual(t, node1, node2, "Different shardIDs in the same group should not result in the same node")
}

func TestPickNodeRemoval(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	setupGroup(selector)
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})
	selector.RemoveNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	node, err := selector.Pick("group1", "", 0, 0)
	assert.NoError(t, err)
	assert.Equal(t, "node2", node)
}

func TestPickConsistentSelectionAfterRemoval(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	setupGroup(selector)
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node3"}})
	_, err := selector.Pick("group1", "", 0, 0)
	assert.NoError(t, err)
	_, err = selector.Pick("group1", "", 1, 0)
	assert.NoError(t, err)
	node, err := selector.Pick("group1", "", 1, 0)
	assert.NoError(t, err)
	assert.Equal(t, "node2", node)
	selector.RemoveNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})
	node, err = selector.Pick("group1", "", 1, 0)
	assert.NoError(t, err)
	assert.Equal(t, "node3", node)
}

func TestOwnersIncludeNodesThatAreDown(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	// group0 takes the first position, so the shard ID alone does not tell where a shard of group1 sits.
	selector.(*roundRobinSelector).OnAddOrUpdate(schema.Metadata{
		TypeMeta: schema.TypeMeta{Kind: schema.KindGroup},
		Spec: &commonv1.Group{
			Metadata:     &commonv1.Metadata{Name: "group0"},
			Catalog:      commonv1.Catalog_CATALOG_TRACE,
			ResourceOpts: &commonv1.ResourceOpts{ShardNum: 1},
		},
	})
	setupGroup(selector)
	expected := []string{"node3", "node1", "node2"}
	for _, name := range expected {
		selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: name}})
	}
	for shardID, want := range [][]string{{"node2", "node3"}, {"node1", "node3"}} {
		for replica := range uint32(2) {
			picked, err := selector.Pick("group1", "", uint32(shardID), replica)
			assert.NoError(t, err)
			assert.Contains(t, want, picked)
		}
	}

	selector.RemoveNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node3"}})
	// node4 is up but not configured. It sorts last, where it takes the second copy of shard 1 from node1.
	for _, tc := range []struct {
		available string
		want      [][]string
	}{
		{want: [][]string{{"node2", "node3"}, {"node1", "node3"}}},
		{available: "node4", want: [][]string{{"node2", "node3"}, {"node3", "node4"}}},
	} {
		if tc.available != "" {
			selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: tc.available}})
		}
		for shardID, want := range tc.want {
			owners, err := selector.Owners("group1", uint32(shardID), 2, expected)
			assert.NoError(t, err)
			assert.Equal(t, want, owners)
		}
	}
	assert.Equal(t, []string{"node3", "node1", "node2"}, expected, "the configured list must not be reordered")

	owners, err := selector.Owners("group1", 0, 9, expected)
	assert.NoError(t, err)
	assert.Equal(t, []string{"node1", "node2", "node3", "node4"}, owners)
	_, err = selector.Owners("unknown", 0, 2, expected)
	assert.Error(t, err)
}

func TestOwnersWithoutNodes(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	setupGroup(selector)
	_, err := selector.Owners("group1", 0, 1, nil)
	assert.ErrorIs(t, err, errNoNodesAvailable)
	owners, err := selector.Owners("group1", 0, 1, []string{"node1"})
	assert.NoError(t, err)
	assert.Equal(t, []string{"node1"}, owners)
}

func TestCleanupGroup(t *testing.T) {
	selector := &roundRobinSelector{
		nodes: make([]string, 0),
	}
	setupGroup(selector)
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})
	_, err := selector.Pick("group1", "", 0, 0)
	assert.NoError(t, err)
	selector.OnDelete(groupSchema)
	_, err = selector.Pick("group1", "", 0, 0)
	assert.Error(t, err)
}

func TestSortNodeEntries(t *testing.T) {
	selector := &roundRobinSelector{
		nodes: make([]string, 0),
	}
	setupGroup(selector)
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node3"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})
	assert.EqualValues(t, []string{"node1", "node2", "node3"}, selector.nodes)
}

func TestStringer(t *testing.T) {
	selector := NewRoundRobinSelector("test", nil)
	assert.Empty(t, selector.String())
	setupGroup(selector)
	assert.JSONEq(t, `{"group1-0-0":"no nodes available","group1-1-0":"no nodes available"}`, selector.String())
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node3"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})
	assert.JSONEq(t, `{"group1-0-0":"node1","group1-1-0":"node2"}`, selector.String())
}

func TestStringerConcurrentMutationNoDeadlock(t *testing.T) {
	s := NewRoundRobinSelector("test", nil)
	selector := s.(*roundRobinSelector)
	selector.OnAddOrUpdate(schema.Metadata{
		TypeMeta: schema.TypeMeta{
			Kind: schema.KindGroup,
		},
		Spec: &commonv1.Group{
			Metadata: &commonv1.Metadata{
				Name: "group1",
			},
			Catalog: commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum: 64,
				Replicas: 1,
			},
		},
	})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})

	churnNode := &databasev1.Node{Metadata: &commonv1.Metadata{Name: "node3"}}
	start := make(chan struct{})
	done := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for range 200 {
			_ = selector.String()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for range 200 {
			selector.AddNode(churnNode)
			selector.RemoveNode(churnNode)
		}
	}()

	close(start)
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock: roundRobinSelector.String() blocked concurrently with AddNode/RemoveNode")
	}
}

func TestChangeShard(t *testing.T) {
	s := NewRoundRobinSelector("test", nil)
	selector := s.(*roundRobinSelector)
	setupGroup(selector)
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node1"}})
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})
	_, err := selector.Pick("group1", "", 0, 0)
	assert.NoError(t, err)
	_, err = selector.Pick("group1", "", 1, 0)
	assert.NoError(t, err)
	// Reduce shard number to 1
	selector.OnAddOrUpdate(groupSchema1)
	_, err = selector.Pick("group1", "", 0, 0)
	assert.NoError(t, err)
	_, err = selector.Pick("group1", "", 1, 0)
	assert.Error(t, err)
	// Restore shard number to 2
	setupGroup(selector)
	node1, err := selector.Pick("group1", "", 0, 0)
	assert.NoError(t, err)
	node2, err := selector.Pick("group1", "", 1, 0)
	assert.NoError(t, err)
	assert.NotEqual(t, node1, node2)
}

var (
	groupSchema = schema.Metadata{
		TypeMeta: schema.TypeMeta{
			Kind: schema.KindGroup,
		},
		Spec: &commonv1.Group{
			Metadata: &commonv1.Metadata{
				Name: "group1",
			},
			Catalog: commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum: 2,
			},
		},
	}
	groupSchema1 = schema.Metadata{
		TypeMeta: schema.TypeMeta{
			Kind: schema.KindGroup,
		},
		Spec: &commonv1.Group{
			Metadata: &commonv1.Metadata{
				Name: "group1",
			},
			Catalog: commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum: 1,
			},
		},
	}
)

func setupGroup(selector Selector) {
	selector.(*roundRobinSelector).OnAddOrUpdate(groupSchema)
}
