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

package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

const (
	host         = "127.0.0.1"
	startTimeout = time.Minute
	// syncedAfter is how long the write queue must stay empty until every part counts as synced. It is longer
	// than the flush timeout and the sync interval of the liaison together.
	syncedAfter = 2500 * time.Millisecond
)

// process is one server process.
type process struct {
	cmd     *exec.Cmd
	done    chan struct{}
	logPath string
}

func startProcess(binary, logPath string, args ...string) (*process, error) {
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	defer logFile.Close()
	cmd := exec.Command(binary, args...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	p := &process{cmd: cmd, done: make(chan struct{}), logPath: logPath}
	go func() {
		_ = cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

func (p *process) running() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// kill ends a process whose data is not needed anymore.
func (p *process) kill() {
	if p != nil {
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func (p *process) stop() {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

type dataNode struct {
	process *process
	addr    string
	args    []string
}

// cluster is a liaison with two data nodes, each in its own process, on a fresh directory.
type cluster struct {
	conn        *grpc.ClientConn
	liaison     *process
	binary      string
	dir         string
	liaisonAddr string
	liaisonArgs []string
	nodes       [2]dataNode
}

func newCluster(ctx context.Context, binary, dir string) (*cluster, error) {
	c, err := configureCluster(binary, dir)
	if err != nil {
		return nil, err
	}
	if err = c.start(ctx); err != nil {
		c.close()
		return nil, err
	}
	return c, nil
}

// configureCluster prepares an empty directory and the arguments of every process, but starts none.
func configureCluster(binary, dir string) (*cluster, error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	c := &cluster{binary: binary, dir: dir}
	var ports portReserver
	for i := range c.nodes {
		c.nodes[i] = c.configureNode(i, &ports)
	}
	internalAddr := c.configureLiaison(&ports)
	// The processes need the ports now.
	if err := ports.release(); err != nil {
		return nil, fmt.Errorf("reserve ports: %w", err)
	}
	if err := os.WriteFile(c.discoveryPath(), []byte(c.discovery(internalAddr)), 0o600); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *cluster) configureNode(i int, ports *portReserver) dataNode {
	root, grpcPort := filepath.Join(c.dir, fmt.Sprintf("data-%d", i)), ports.next()
	return dataNode{
		addr: net.JoinHostPort(host, grpcPort),
		args: append([]string{
			"data", "--grpc-port=" + grpcPort, "--http-port=" + ports.next(), "--property-repair-gossip-grpc-port=" + ports.next(),
			"--schema-server-grpc-host=" + host, "--schema-server-grpc-port=" + ports.next(),
			"--property-root-path=" + root, "--schema-server-root-path=" + root,
		}, c.commonArgs(root, ports)...),
	}
}

// configureLiaison returns the address that the data nodes use. Clients use c.liaisonAddr.
func (c *cluster) configureLiaison(ports *portReserver) string {
	clientPort, internalPort := ports.next(), ports.next()
	c.liaisonAddr = net.JoinHostPort(host, clientPort)
	nodeAddrs := make([]string, 0, len(c.nodes))
	for i := range c.nodes {
		nodeAddrs = append(nodeAddrs, c.nodes[i].addr)
	}
	c.liaisonArgs = append([]string{
		"liaison", "--grpc-port=" + clientPort, "--http-host=" + host, "--http-port=" + ports.next(), "--http-grpc-addr=" + c.liaisonAddr,
		"--liaison-server-grpc-host=" + host, "--liaison-server-grpc-port=" + internalPort, "--liaison-server-http-port=" + ports.next(),
		"--data-node-list=" + strings.Join(nodeAddrs, ","),
		"--trace-flush-timeout=500ms", "--trace-sync-interval=1s",
	}, c.commonArgs(filepath.Join(c.dir, "liaison"), ports)...)
	return net.JoinHostPort(host, internalPort)
}

func (c *cluster) commonArgs(root string, ports *portReserver) []string {
	return []string{
		"--node-host-provider=flag", "--node-host=" + host, "--grpc-host=" + host,
		"--stream-root-path=" + root, "--measure-root-path=" + root, "--trace-root-path=" + root,
		"--node-discovery-mode=file", "--node-discovery-file-path=" + c.discoveryPath(),
		"--node-discovery-file-fetch-interval=1s",
		"--observability-listener-addr=" + net.JoinHostPort(host, ports.next()),
		"--pprof-listener-addr=" + net.JoinHostPort(host, ports.next()),
		"--logging-level=warn",
	}
}

func (c *cluster) discoveryPath() string { return filepath.Join(c.dir, "nodes.yaml") }

func (c *cluster) discovery(liaisonAddr string) string {
	var b strings.Builder
	b.WriteString("nodes:\n")
	for i := range c.nodes {
		fmt.Fprintf(&b, "  - name: data-%d\n    grpc_address: %s\n", i, c.nodes[i].addr)
	}
	fmt.Fprintf(&b, "  - name: liaison\n    grpc_address: %s\n", liaisonAddr)
	return b.String()
}

// start runs the processes and waits until the cluster takes traces.
func (c *cluster) start(ctx context.Context) error {
	for i := range c.nodes {
		if err := c.startNode(ctx, i); err != nil {
			return err
		}
	}
	if err := c.startLiaison(ctx); err != nil {
		return err
	}
	if err := c.waitActive(ctx, 0, 1); err != nil {
		return err
	}
	if err := createSchema(ctx, c.conn); err != nil {
		return err
	}
	return warmUp(ctx, c)
}

func (c *cluster) close() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.liaison.kill()
	for i := range c.nodes {
		c.nodes[i].process.kill()
	}
}

func (c *cluster) dial() (*grpc.ClientConn, error) {
	return grpc.NewClient(c.liaisonAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<20)))
}

func (c *cluster) startNode(ctx context.Context, i int) (err error) {
	logf("starting data node %d", i)
	node := &c.nodes[i]
	if node.process, err = startProcess(c.binary, filepath.Join(c.dir, fmt.Sprintf("data-%d.log", i)), node.args...); err != nil {
		return err
	}
	return waitServing(ctx, node.process, node.addr)
}

func (c *cluster) startLiaison(ctx context.Context) (err error) {
	logf("starting the liaison")
	if c.liaison, err = startProcess(c.binary, filepath.Join(c.dir, "liaison.log"), c.liaisonArgs...); err != nil {
		return err
	}
	if c.conn == nil {
		if c.conn, err = c.dial(); err != nil {
			return err
		}
	}
	return waitServing(ctx, c.liaison, c.liaisonAddr)
}

func waitServing(ctx context.Context, p *process, addr string) error {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := grpc_health_v1.NewHealthClient(conn)
	return poll(ctx, addr+" to serve", startTimeout, func() (bool, error) {
		if !p.running() {
			return false, fmt.Errorf("the server exited, see %s", p.logPath)
		}
		callCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		resp, checkErr := client.Check(callCtx, &grpc_health_v1.HealthCheckRequest{})
		return checkErr == nil && resp.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING, checkErr
	})
}

func (c *cluster) stopNode(ctx context.Context, i int) error {
	logf("stopping data node %d", i)
	c.nodes[i].process.stop()
	return c.waitActive(ctx, 1-i)
}

// waitActive waits until the liaison sends data to exactly the given nodes.
func (c *cluster) waitActive(ctx context.Context, indexes ...int) error {
	want := make([]string, 0, len(indexes))
	for _, i := range indexes {
		want = append(want, c.nodes[i].addr)
	}
	slices.Sort(want)
	client := databasev1.NewClusterStateServiceClient(c.conn)
	return poll(ctx, fmt.Sprintf("the liaison to use %v", want), startTimeout, func() (bool, error) {
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		state, err := client.GetClusterState(callCtx, &databasev1.GetClusterStateRequest{})
		if err != nil {
			return false, err
		}
		active := slices.Sorted(slices.Values(state.GetRouteTables()["tire2"].GetActive()))
		return slices.Equal(active, want), fmt.Errorf("it uses %v", active)
	})
}

// waitSynced waits until the liaison has sent every part and returns when the last one left the write queue.
func (c *cluster) waitSynced(ctx context.Context) (time.Time, error) {
	pattern := filepath.Join(c.dir, "liaison", "trace", "data", groupName, "shard-*", strings.Repeat("[0-9a-f]", 16))
	lastSeen := time.Now()
	err := poll(ctx, "the write queue to empty", 5*time.Minute, func() (bool, error) {
		parts, err := filepath.Glob(pattern)
		if err != nil {
			return false, err
		}
		if len(parts) > 0 {
			lastSeen = time.Now()
		}
		return time.Since(lastSeen) > syncedAfter, fmt.Errorf("%d parts left", len(parts))
	})
	return lastSeen, err
}

// queueSize is the content of the handoff queue on disk.
type queueSize struct {
	Parts int   `json:"parts"`
	Bytes int64 `json:"bytes"`
}

func (c *cluster) queueDir(node int) string {
	return filepath.Join(c.dir, "liaison", "trace", "data", "handoff", "nodes", strings.ReplaceAll(c.nodes[node].addr, ":", "_"))
}

func (c *cluster) queueSize() (queueSize, error) {
	var total queueSize
	for i := range c.nodes {
		parts, err := queuedParts(c.queueDir(i))
		if err != nil {
			return total, err
		}
		total.Parts += len(parts)
		for _, part := range parts {
			err = filepath.WalkDir(filepath.Join(c.queueDir(i), part), func(_ string, entry fs.DirEntry, walkErr error) error {
				// Skip the bookkeeping of the queue.
				if walkErr != nil || entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
					return walkErr
				}
				info, infoErr := entry.Info()
				if infoErr != nil {
					return infoErr
				}
				total.Bytes += info.Size()
				return nil
			})
			if err != nil {
				return total, err
			}
		}
	}
	return total, nil
}

// queuedParts lists the part directories of a node's queue.
func queuedParts(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	var parts []string
	for _, entry := range entries {
		// A part is assembled in a .tmp directory first.
		if entry.IsDir() && filepath.Ext(entry.Name()) != ".tmp" {
			parts = append(parts, entry.Name())
		}
	}
	return parts, nil
}

// drainResult tells how fast the queue of a recovered node emptied.
type drainResult struct {
	// StartSeconds is the time from the node being up to the first part leaving the queue.
	StartSeconds float64 `json:"start_seconds"`
	// DrainSeconds is the time from then until the queue is empty.
	DrainSeconds float64 `json:"drain_seconds"`
}

// recoverNode starts a stopped node again and waits until its queue is empty. It returns nil if nothing was queued.
func (c *cluster) recoverNode(ctx context.Context, i int) (*drainResult, error) {
	dir := c.queueDir(i)
	before, err := queuedParts(dir)
	if err != nil {
		return nil, err
	}
	if err = c.startNode(ctx, i); err != nil {
		return nil, err
	}
	up := time.Now()
	if len(before) == 0 {
		return nil, c.waitActive(ctx, 0, 1)
	}
	var first time.Time
	err = poll(ctx, "the handoff queue to drain", 10*time.Minute, func() (bool, error) {
		parts, listErr := queuedParts(dir)
		if listErr != nil {
			return false, listErr
		}
		if first.IsZero() && len(parts) < len(before) {
			first = time.Now()
		}
		return len(parts) == 0, fmt.Errorf("%d parts left", len(parts))
	})
	if err != nil {
		return nil, err
	}
	return &drainResult{StartSeconds: first.Sub(up).Seconds(), DrainSeconds: time.Since(first).Seconds()}, nil
}

// exportQueue copies a node's queue into the layout of the base, <part ID>/<part type>, which the pull request reads
// too. It renumbers the parts, because that layout has no room for parts of two shards with the same ID.
func exportQueue(src, dst string) (int, error) {
	if err := os.RemoveAll(dst); err != nil {
		return 0, err
	}
	parts, err := queuedParts(src)
	if err != nil {
		return 0, err
	}
	for i, part := range parts {
		// The part types are in a directory named after the group.
		partDir := filepath.Join(dst, fmt.Sprintf("%016x", i+1))
		if err = os.CopyFS(partDir, os.DirFS(filepath.Join(src, part, groupName))); err != nil {
			return 0, err
		}
	}
	return len(parts), nil
}

// importQueue makes the exported queue the queue of a node. The liaison must be down.
func (c *cluster) importQueue(src string, node int) error {
	dst := c.queueDir(node)
	if err := os.RemoveAll(dst); err != nil {
		return err
	}
	if err := os.CopyFS(dst, os.DirFS(src)); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dst, ".node_info"), []byte(c.nodes[node].addr), 0o600)
}

// portReserver hands out free ports. It listens on them until release, so that none is handed out twice.
type portReserver struct {
	err       error
	listeners []net.Listener
}

// next returns a free port. Any error is returned by release.
func (r *portReserver) next() string {
	listener, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		r.err = errors.Join(r.err, err)
		return "0"
	}
	r.listeners = append(r.listeners, listener)
	return strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
}

func (r *portReserver) release() error {
	err := r.err
	for _, listener := range r.listeners {
		err = errors.Join(err, listener.Close())
	}
	r.err, r.listeners = nil, nil
	return err
}
