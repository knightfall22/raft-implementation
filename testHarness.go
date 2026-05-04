package raft

import (
	"fmt"
	"log"
	"testing"
	"time"
)

func init() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
}

type Harness struct {
	// cluster is a list of all the raft servers participating in a cluster.
	cluster []*Server

	// connected has a bool per server in cluster, specifying whether this server
	// is currently connected to peers (if false, it's partitioned and no messages
	// will pass to or from it).
	connected []bool

	n int
	t *testing.T
}

// NewHarness creates a new test Harness, initialized with n servers connected
// to each other.
func NewHarness(t *testing.T, n int) *Harness {
	ns := make([]*Server, n)
	connected := make([]bool, n)
	ready := make(chan struct{})

	// Create all Servers in this cluster, assign ids and peer ids.
	for i := range n {
		peerIDs := make([]int, 0)

		for p := range n {
			if p != i {
				peerIDs = append(peerIDs, p)
			}
		}

		ns[i] = NewServer(i, peerIDs, ready)
		ns[i].Serve()
	}

	for i := range n {
		for j := range n {
			if i != j {
				ns[i].ConnectToPeer(j, ns[j].GetListenerAddr())
			}
		}

		connected[i] = true
	}

	fmt.Printf(
		"List of clients: %+v\n",
		ns[0].peerClients[0],
	)
	close(ready)

	return &Harness{
		cluster:   ns,
		connected: connected,
		n:         n,
		t:         t,
	}
}

// Shutdown shuts down all the servers in the harness and waits for them to
// stop running.
func (h *Harness) Shutdown() {
	for i := range h.n {
		h.cluster[i].DisconnectAll()
		h.connected[i] = false
	}

	for i := range h.n {
		h.cluster[i].Shutdown()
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

// ReconnectPeer connects a server to all other servers in the cluster.
func (h *Harness) ReconnectPeer(id int) {
	tlog("Reconnect %d", id)

	for j := range h.n {
		if j != id {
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

func tlog(format string, a ...any) {
	format = "[TEST] " + format
	log.Printf(format, a...)
}

func sleepMs(n int) {
	time.Sleep(time.Duration(n) * time.Millisecond)
}
