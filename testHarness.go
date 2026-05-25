package raft

import (
	"bytes"
	"fmt"
	"log"
	"os"
	"sync"
	"testing"
	"time"
)

func init() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
}

type Harness struct {
	// cluster is a list of all the raft servers participating in a cluster.
	cluster []*Server

	storage []Storage

	// connected has a bool per server in cluster, specifying whether this server
	// is currently connected to peers (if false, it's partitioned and no messages
	// will pass to or from it).
	connected []bool

	// commitChans has a channel per server in cluster with the commit channel for
	// that server.
	commitChans []chan CommitEntry

	// commits at index i holds the sequence of commits made by server i so far.
	// It is populated by goroutines that listen on the corresponding commitChans
	// channel.
	commits [][]CommitEntry

	// alive has a bool per server in cluster, specifying whether this server is
	// currently alive (false means it has crashed and wasn't restarted yet).
	// connected implies alive.
	alive []bool

	mu sync.Mutex

	tmpDirs []string

	n int
	t testing.TB
}

// NewHarness creates a new test Harness, initialized with n servers connected
// to each other.
// NewHarness creates a new test Harness, initialized with n servers connected
// to each other.
func NewHarness(t testing.TB, n int) *Harness {
	ns := make([]*Server, n)
	connected := make([]bool, n)
	commitChans := make([]chan CommitEntry, n)
	commits := make([][]CommitEntry, n)
	alive := make([]bool, n)
	ready := make(chan struct{})
	storage := make([]Storage, n)
	tmpDirs := make([]string, n)

	// Create all Servers in this cluster, assign ids and peer ids.
	for i := range n {
		peerIds := make([]int, 0)
		for p := 0; p < n; p++ {
			if p != i {
				peerIds = append(peerIds, p)
			}
		}

		var err error
		tmpDirs[i], err = os.MkdirTemp("", "bolt-db-*")
		if err != nil {
			t.Fatal(err)
		}

		fileName := fmt.Sprintf("%s/storage.db", tmpDirs[i])
		storage[i], err = NewBoltStorage(tmpDirs[i], fileName)
		if err != nil {
			t.Fatal(err)
		}
		commitChans[i] = make(chan CommitEntry)
		ns[i] = NewServer(i, peerIds, ready, commitChans[i], storage[i])
		ns[i].Serve()
		alive[i] = true
	}

	// Connect all peers to each other.
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			if i != j {
				ns[i].ConnectToPeer(j, ns[j].GetListenerAddr())
			}
		}
		connected[i] = true
	}
	close(ready)

	h := &Harness{
		cluster:     ns,
		commitChans: commitChans,
		commits:     commits,
		connected:   connected,
		storage:     storage,
		alive:       alive,
		n:           n,
		t:           t,
	}
	for i := range n {
		go h.collectCommits(i)
	}

	return h
}

// Shutdown shuts down all the servers in the harness and waits for them to
// stop running.
func (h *Harness) Shutdown() {
	for i := range h.n {
		h.cluster[i].DisconnectAll()
		h.connected[i] = false
	}

	for i := range h.n {
		if h.alive[i] {
			h.alive[i] = false
			h.cluster[i].Shutdown()
		}
	}

	for i := 0; i < h.n; i++ {
		close(h.commitChans[i])
	}

	for i := range h.tmpDirs {
		os.RemoveAll(h.tmpDirs[i])
	}
}

// DisconnectPeer disconnects a server from all other servers in the cluster.
func (h *Harness) DisconnectPeer(peerID int) {
	tlog("Disconnected peer: [%d]", peerID)
	h.cluster[peerID].DisconnectAll()

	for j := range h.n {
		if j != peerID {
			h.cluster[j].Disconnect(peerID)
		}
	}

	h.connected[peerID] = false
}

// CrashPeer "crashes" a server by disconnecting it from all peers and then
// asking it to shut down. We're not going to use the same server instance
// again, but its storage is retained.
func (h *Harness) CrashPeer(id int) {
	tlog("Crash %d", id)
	h.DisconnectPeer(id)
	h.alive[id] = false
	h.cluster[id].Shutdown()

	// Clear out the commits slice for the crashed server; Raft assumes the client
	// has no persistent state. Once this server comes back online it will replay
	// the whole log to us.
	h.mu.Lock()
	h.commits[id] = h.commits[id][:0]
	h.mu.Unlock()
}

// CheckSingleLeader checks that only a single server thinks it's the leader.
// Returns the leader's id and term. It retries several times if no leader is
// identified yet.
// CheckSingleLeader checks that only a single server thinks it's the leader.
// Returns the leader's id and term. It retries several times if no leader is
// identified yet.
func (h *Harness) CheckSingleLeader() (int, int) {
	for range 5 {
		leaderID := -1
		leaderTerm := -1

		for i := range h.n {
			_, term, isLeader := h.cluster[i].cm.Report()
			if !h.connected[i] {
				continue
			}
			if isLeader {
				if leaderID < 0 {
					leaderID = i
					leaderTerm = term
				} else {

					h.t.Fatalf("both %d and %d think they're leaders", leaderID, i)
				}
			}
		}

		if leaderID >= 0 {
			return leaderID, leaderTerm
		}

		sleepMs(150)
	}

	h.t.Fatalf("leader not found")
	return -1, -1
}

// CheckNoLeader checks that no connected server considers itself the leader.
func (h *Harness) CheckNoLeader() {
	for i := range h.n {
		if h.connected[i] {
			_, _, isLeader := h.cluster[i].cm.Report()
			if isLeader {
				h.t.Fatalf("server %d leader; want none", i)
			}
		}
	}
}

// RestartPeer "restarts" a server by creating a new Server instance and giving
// it the appropriate storage, reconnecting it to peers.
func (h *Harness) RestartPeer(id int) {
	if h.alive[id] {
		log.Fatalf("id=%d is alive in RestartPeer", id)
	}
	tlog("Restart %d", id)

	peerIds := make([]int, 0)
	for p := 0; p < h.n; p++ {
		if p != id {
			peerIds = append(peerIds, p)
		}
	}

	ready := make(chan struct{})
	h.cluster[id] = NewServer(id, peerIds, ready, h.commitChans[id], h.storage[id])
	h.cluster[id].Serve()
	h.ReconnectPeer(id)
	close(ready)
	h.alive[id] = true
	sleepMs(20)
}

// ReconnectPeer connects a server to all other servers in the cluster.
func (h *Harness) ReconnectPeer(id int) {
	tlog("Reconnect %d", id)

	for j := range h.n {
		if j != id && h.alive[j] {
			err := h.cluster[id].ConnectToPeer(j, h.cluster[j].GetListenerAddr())
			if err != nil {
				h.t.Fatal(err)
			}

			err = h.cluster[j].ConnectToPeer(id, h.cluster[id].GetListenerAddr())
			if err != nil {
				h.t.Fatal(err)
			}
		}
	}

	h.connected[id] = true
}

// CheckNotCommitted verifies that no command equal to cmd has been committed
// by any of the active servers yet.
func (h *Harness) CheckNotCommitted(cmd []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for i := 0; i < h.n; i++ {
		if h.connected[i] {
			for c := 0; c < len(h.commits[i]); c++ {
				gotCmd := h.commits[i][c].Command.([]byte)
				if bytes.Equal(gotCmd, cmd) {
					h.t.Errorf("found %d at commits[%d][%d], expected none", cmd, i, c)
				}
			}
		}
	}
}

// CheckCommitted verifies that all connected servers have cmd committed with
// the same index. It also verifies that all commands *before* cmd in
// the commit sequence match. For this to work properly, all commands submitted
// to Raft should be unique positive ints.
// Returns the number of servers that have this command committed, and its
// log index.

func (h *Harness) CheckCommitted(cmd []byte, silentId int) (nc int, index int) {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Find the length of the commits slice for connected servers.
	commitsLen := -1
	for i := 0; i < h.n; i++ {
		if h.connected[i] {
			if silentId == i {
				continue
			}
			if commitsLen >= 0 {
				// If this was set already, expect the new length to be the same.
				if len(h.commits[i]) != commitsLen {
					h.t.Fatalf("len(commits[%d]) = %d, commitsLen = %d", i, len(h.commits[i]), commitsLen)
				}
			} else {
				commitsLen = len(h.commits[i])
			}
		}
	}

	// Check consistency of commits from the start and to the command we're asked
	// about. This loop will return once a command=cmd is found.
	for c := 0; c < commitsLen; c++ {
		cmdAtC := []byte{}
		for i := 0; i < h.n; i++ {
			if h.connected[i] {
				if silentId == i && len(h.commits[i]) <= c {
					continue
				}
				cmdOfN := h.commits[i][c].Command.([]byte)
				if len(cmdAtC) > 0 {
					if !bytes.Equal(cmdOfN, cmdAtC) {
						h.t.Errorf("got %v, want %v at h.commits[%v][%v]", cmdOfN, cmdAtC, i, c)
					}
				} else {
					cmdAtC = cmdOfN
				}
			}
		}

		if bytes.Equal(cmdAtC, cmd) {
			// Check consistency of Index.
			index := -1
			nc := 0
			for i := 0; i < h.n; i++ {
				if h.connected[i] {
					if silentId == i && len(h.commits[i]) <= c {
						continue
					}
					if index >= 0 && h.commits[i][c].Index != index {
						if silentId == i {
							continue
						}
						h.t.Errorf("got Index=%d, want %d at h.commits[%d][%d]", h.commits[i][c].Index, index, i, c)
					} else {
						index = h.commits[i][c].Index
					}
					nc++
				}
			}
			return nc, index
		}
	}

	// If there's no early return, we haven't found the command we were looking
	// for.
	h.t.Errorf("cmd=%v not found in commits", cmd)
	return -1, -1
}

// CheckCommittedN verifies that cmd was committed by exactly n connected
// servers.
func (h *Harness) CheckCommittedN(cmd []byte, n int) {
	nc, _ := h.CheckCommitted(cmd, -1)
	if nc != n {
		h.t.Errorf("CheckCommittedN got nc=%d, want %d", nc, n)
	}
}

// SubmitToServer submits the command to serverId.
func (h *Harness) SubmitToServer(serverId int, cmd []byte) int {
	return h.cluster[serverId].cm.Submit(cmd)
}

func tlog(format string, a ...any) {
	format = "[TEST] " + format
	log.Printf(format, a...)
}

func sleepMs(n int) {
	time.Sleep(time.Duration(n) * time.Millisecond)
}

// collectCommits reads channel commitChans[i] and adds all received entries
// to the corresponding commits[i]. It's blocking and should be run in a
// separate goroutine. It returns when commitChans[i] is closed.
func (h *Harness) collectCommits(i int) {
	for c := range h.commitChans[i] {
		h.mu.Lock()
		tlog("collectCommits(%d) got %+v", i, c)
		h.commits[i] = append(h.commits[i], c)
		h.mu.Unlock()
	}
}
