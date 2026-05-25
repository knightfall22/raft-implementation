package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
)

func TestElctionBasics(t *testing.T) {
	h := NewHarness(t, 5)
	defer h.Shutdown()

	h.CheckSingleLeader()
}

func TestElectionLeaderDisconnect(t *testing.T) {
	h := NewHarness(t, 5)
	defer h.Shutdown()

	origLeaderId, origTerm := h.CheckSingleLeader()

	h.DisconnectPeer(origLeaderId)
	sleepMs(350)

	newLeaderId, newTerm := h.CheckSingleLeader()
	if newLeaderId == origLeaderId {
		t.Errorf("want new leader to be different from orig leader")
	}
	if newTerm <= origTerm {
		t.Errorf("want newTerm <= origTerm, got %d and %d", newTerm, origTerm)
	}
}

func TestElectionLeaderAndAnotherDisconnect(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()

	h.DisconnectPeer(origLeaderId)
	otherId := (origLeaderId + 1) % 3
	h.DisconnectPeer(otherId)

	//no quorom
	sleepMs(450)
	h.CheckNoLeader()

	// Reconnect one other server; now we'll have quorum.
	h.ReconnectPeer(otherId)

	sleepMs(150)
	h.CheckSingleLeader()
}

func TestDisconnectAllThenRestore(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	sleepMs(100)
	//	Disconnect all servers from the start. There will be no leader.
	for i := range 3 {
		h.DisconnectPeer(i)
	}
	sleepMs(450)
	h.CheckNoLeader()

	// Reconnect all servers. A leader will be found.
	for i := range 3 {
		h.ReconnectPeer(i)
	}

	h.CheckSingleLeader()
}

func TestElectionLeaderDisconnectThenReconnect(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()

	h.DisconnectPeer(origLeaderId)
	sleepMs(350)

	newLeaderId, newTerm := h.CheckSingleLeader()

	h.ReconnectPeer(origLeaderId)
	sleepMs(150)

	againLeaderId, againTerm := h.CheckSingleLeader()

	if newLeaderId != againLeaderId {
		t.Errorf("again leader id got %d; want %d", againLeaderId, newLeaderId)
	}
	if againTerm != newTerm {
		t.Errorf("again term got %d; want %d", againTerm, newTerm)
	}

}

func TestElectionLeaderDisconnectThenReconnect5(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 5)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()

	h.DisconnectPeer(origLeaderId)
	sleepMs(350)

	newLeaderId, newTerm := h.CheckSingleLeader()

	h.ReconnectPeer(origLeaderId)
	sleepMs(150)

	againLeaderId, againTerm := h.CheckSingleLeader()

	if newLeaderId != againLeaderId {
		t.Errorf("again leader id got %d; want %d", againLeaderId, newLeaderId)
	}
	if againTerm != newTerm {
		t.Errorf("again term got %d; want %d", againTerm, newTerm)
	}

}

func TestElectionFollowerComesBack(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, origTerm := h.CheckSingleLeader()

	otherId := (origLeaderId + 1) % 3
	h.DisconnectPeer(otherId)
	sleepMs(650)
	h.ReconnectPeer(otherId)

	sleepMs(150)

	_, newTerm := h.CheckSingleLeader()
	if newTerm <= origTerm {
		t.Errorf("newTerm=%d, origTerm=%d", newTerm, origTerm)
	}

}

func TestElectionDisconnectLoop(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	for range 5 {
		leaderId, _ := h.CheckSingleLeader()

		h.DisconnectPeer(leaderId)
		otherId := (leaderId + 1) % 3
		h.DisconnectPeer(otherId)
		sleepMs(310)
		h.CheckNoLeader()

		// Reconnect both.
		h.ReconnectPeer(otherId)
		h.ReconnectPeer(leaderId)

		// Give it time to settle
		sleepMs(150)
	}
}

func TestCommitOneCommand(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()

	b, _ := json.Marshal(42)
	tlog("submitting 42 to %d", origLeaderId)
	isLeader := h.SubmitToServer(origLeaderId, b)
	if isLeader == -1 {
		t.Errorf("want id=%d leader, but it's not", origLeaderId)
	}

	sleepMs(150)
	h.CheckCommittedN(b, 3)
}

func TestSubmitNonLeaderFails(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()
	sid := (origLeaderId + 1) % 3
	tlog("submitting 42 to %d", sid)

	b, _ := json.Marshal(42)
	isLeader := h.SubmitToServer(sid, b)
	if isLeader != -1 {
		t.Errorf("want id=%d !leader, but it is", sid)
	}
	sleepMs(10)
}

func TestCommitMultipleCommands(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()

	values := []int{42, 55, 81}
	for _, v := range values {
		tlog("submitting %d to %d", v, origLeaderId)
		b, _ := json.Marshal(v)
		isLeader := h.SubmitToServer(origLeaderId, b)
		if isLeader == -1 {
			t.Errorf("want id=%d leader, but it's not", origLeaderId)
		}
		sleepMs(100)
	}

	sleepMs(150)
	b1, _ := json.Marshal(42)
	b2, _ := json.Marshal(55)
	b3, _ := json.Marshal(81)

	nc, i1 := h.CheckCommitted(b1, -1)
	_, i2 := h.CheckCommitted(b2, -1)
	if nc != 3 {
		t.Errorf("want nc=3, got %d", nc)
	}
	if i1 >= i2 {
		t.Errorf("want i1<i2, got i1=%d i2=%d", i1, i2)
	}

	_, i3 := h.CheckCommitted(b3, -1)
	if i2 >= i3 {
		t.Errorf("want i2<i3, got i2=%d i3=%d", i2, i3)
	}
}

func TestCommitWithDisconnectionAndRecover(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	// Submit a couple of values to a fully connected cluster.
	origLeaderId, _ := h.CheckSingleLeader()

	b1 := []byte{0}
	b2 := []byte{6}
	b3 := []byte{7}

	h.SubmitToServer(origLeaderId, b1)
	h.SubmitToServer(origLeaderId, b2)

	sleepMs(250)
	h.CheckCommittedN(b2, 3)

	dPeerId := (origLeaderId + 1) % 3
	h.DisconnectPeer(dPeerId)
	sleepMs(250)

	// Submit a new command; it will be committed but only to two servers.
	h.SubmitToServer(origLeaderId, b3)
	sleepMs(250)
	h.CheckCommittedN(b3, 2)

	// Now reconnect dPeerId and wait a bit; it should find the new command too.
	h.ReconnectPeer(dPeerId)
	sleepMs(200)
	h.CheckSingleLeader()

	sleepMs(150)
	h.CheckCommittedN(b3, 3)
}

func TestNoCommitWithNoQuorum(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	// Submit a couple of values to a fully connected cluster.
	origLeaderId, origTerm := h.CheckSingleLeader()
	h.SubmitToServer(origLeaderId, []byte{5})
	h.SubmitToServer(origLeaderId, []byte{6})

	sleepMs(250)
	h.CheckCommittedN([]byte{6}, 3)

	// Disconnect both followers.
	dPeer1 := (origLeaderId + 1) % 3
	dPeer2 := (origLeaderId + 2) % 3
	h.DisconnectPeer(dPeer1)
	h.DisconnectPeer(dPeer2)
	sleepMs(250)

	h.SubmitToServer(origLeaderId, []byte{8})
	sleepMs(250)
	h.CheckNotCommitted([]byte{8})

	// Reconnect both other servers, we'll have quorum now.
	h.ReconnectPeer(dPeer1)
	h.ReconnectPeer(dPeer2)
	sleepMs(600)

	// 8 is still not committed because the term has changed.
	h.CheckNotCommitted([]byte{8})

	// A new leader will be elected. It could be a different leader, even though
	// the original's log is longer, because the two reconnected peers can elect
	// each other.
	newLeaderId, againTerm := h.CheckSingleLeader()
	if origTerm == againTerm {
		t.Errorf("got origTerm==againTerm==%d; want them different", origTerm)
	}

	// But new values will be committed for sure...
	h.SubmitToServer(newLeaderId, []byte{9})
	h.SubmitToServer(newLeaderId, []byte{10})
	h.SubmitToServer(newLeaderId, []byte{11})
	sleepMs(350)

	for _, v := range [][]byte{{9}, {10}, {11}} {
		h.CheckCommittedN(v, 3)
	}
}

func TestCommitsWithLeaderDisconnects(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 5)
	defer h.Shutdown()

	// Submit a couple of values to a fully connected cluster.
	origLeaderId, _ := h.CheckSingleLeader()
	h.SubmitToServer(origLeaderId, []byte{5})
	h.SubmitToServer(origLeaderId, []byte{6})

	sleepMs(150)
	h.CheckCommittedN([]byte{6}, 5)

	// Leader disconnected...
	h.DisconnectPeer(origLeaderId)
	sleepMs(10)

	// Submit 7 to original leader, even though it's disconnected.
	h.SubmitToServer(origLeaderId, []byte{7})

	sleepMs(150)
	h.CheckNotCommitted([]byte{7})

	newLeaderId, _ := h.CheckSingleLeader()

	// Submit 8 to new leader.
	h.SubmitToServer(newLeaderId, []byte{8})
	sleepMs(150)
	h.CheckCommittedN([]byte{8}, 4)

	// Reconnect old leader and let it settle. The old leader shouldn't be the one
	// winning.
	h.ReconnectPeer(origLeaderId)
	sleepMs(600)

	finalLeaderId, _ := h.CheckSingleLeader()
	if finalLeaderId == origLeaderId {
		t.Errorf("got finalLeaderId==origLeaderId==%d, want them different", finalLeaderId)
	}

	// Submit 9 and check it's fully committed.
	h.SubmitToServer(newLeaderId, []byte{9})
	sleepMs(150)
	h.CheckCommittedN([]byte{9}, 5)
	h.CheckCommittedN([]byte{8}, 5)

	// But 7 is not committed...
	h.CheckNotCommitted([]byte{7})
}

func TestCrashFollower(t *testing.T) {
	// Basic test to verify that crashing a peer doesn't blow up.
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()
	h.SubmitToServer(origLeaderId, []byte{5})

	sleepMs(350)
	h.CheckCommittedN([]byte{5}, 3)

	h.CrashPeer((origLeaderId + 1) % 3)
	sleepMs(350)
	h.CheckCommittedN([]byte{5}, 2)
}

func TestCrashThenRestartFollower(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()
	h.SubmitToServer(origLeaderId, []byte{5})
	h.SubmitToServer(origLeaderId, []byte{6})
	h.SubmitToServer(origLeaderId, []byte{7})

	vals := [][]byte{{5}, {6}, {7}}

	sleepMs(350)
	for _, v := range vals {
		h.CheckCommittedN(v, 3)
	}

	h.CrashPeer((origLeaderId + 1) % 3)
	sleepMs(350)
	for _, v := range vals {
		h.CheckCommittedN(v, 2)
	}

	// Restart the crashed follower and give it some time to come up-to-date.
	h.RestartPeer((origLeaderId + 1) % 3)
	sleepMs(650)
	for _, v := range vals {
		h.CheckCommittedN(v, 3)
	}
}

func TestCrashThenRestartLeader(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()
	h.SubmitToServer(origLeaderId, []byte{5})
	h.SubmitToServer(origLeaderId, []byte{6})
	h.SubmitToServer(origLeaderId, []byte{7})

	vals := [][]byte{{5}, {6}, {7}}

	sleepMs(350)
	for _, v := range vals {
		h.CheckCommittedN(v, 3)
	}

	h.CrashPeer(origLeaderId)
	sleepMs(350)
	for _, v := range vals {
		h.CheckCommittedN(v, 2)
	}

	h.RestartPeer(origLeaderId)
	sleepMs(550)
	for _, v := range vals {
		h.CheckCommittedN(v, 3)
	}
}

func TestCrashThenRestartAll(t *testing.T) {
	defer leaktest.CheckTimeout(t, 100*time.Millisecond)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader()
	h.SubmitToServer(origLeaderId, []byte{5})
	h.SubmitToServer(origLeaderId, []byte{6})
	h.SubmitToServer(origLeaderId, []byte{7})

	vals := [][]byte{{5}, {6}, {7}}

	sleepMs(350)
	for _, v := range vals {
		h.CheckCommittedN(v, 3)
	}

	for i := 0; i < 3; i++ {
		h.CrashPeer((origLeaderId + i) % 3)
	}

	sleepMs(350)

	for i := 0; i < 3; i++ {
		h.RestartPeer((origLeaderId + i) % 3)
	}

	sleepMs(150)
	newLeaderId, _ := h.CheckSingleLeader()

	h.SubmitToServer(newLeaderId, []byte{8})
	sleepMs(250)

	vals = [][]byte{{5}, {6}, {7}, {8}}
	for _, v := range vals {
		h.CheckCommittedN(v, 3)
	}
}

func TestReplaceMultipleLogEntries(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	// Submit a couple of values to a fully connected cluster.
	origLeaderId, _ := h.CheckSingleLeader()
	h.SubmitToServer(origLeaderId, []byte{5})
	h.SubmitToServer(origLeaderId, []byte{6})

	sleepMs(250)
	h.CheckCommittedN([]byte{6}, 3)

	// Leader disconnected...
	h.DisconnectPeer(origLeaderId)
	sleepMs(10)

	// Submit a few entries to the original leader; it's disconnected, so they
	// won't be replicated.
	h.SubmitToServer(origLeaderId, []byte{21})
	sleepMs(5)
	h.SubmitToServer(origLeaderId, []byte{22})
	sleepMs(5)
	h.SubmitToServer(origLeaderId, []byte{23})
	sleepMs(5)
	h.SubmitToServer(origLeaderId, []byte{24})
	sleepMs(5)

	newLeaderId, _ := h.CheckSingleLeader()

	// Submit entries to new leader -- these will be replicated.
	h.SubmitToServer(newLeaderId, []byte{8})
	sleepMs(5)
	h.SubmitToServer(newLeaderId, []byte{9})
	sleepMs(5)
	h.SubmitToServer(newLeaderId, []byte{10})
	sleepMs(250)
	h.CheckNotCommitted([]byte{21})
	h.CheckCommittedN([]byte{10}, 2)

	// Crash/restart new leader to reset its nextIndex, to ensure that the new
	// leader of the cluster (could be the third server after elections) tries
	// to replace the original's servers unreplicated entries from the very end.
	h.CrashPeer(newLeaderId)
	sleepMs(60)
	h.RestartPeer(newLeaderId)

	sleepMs(100)
	finalLeaderId, _ := h.CheckSingleLeader()
	h.ReconnectPeer(origLeaderId)
	sleepMs(400)

	// Submit another entry; this is because leaders won't commit entries from
	// previous terms (paper 5.4.2) so the 8,9,10 may not be committed everywhere
	// after the restart before a new command comes it.
	h.SubmitToServer(finalLeaderId, []byte{11})
	sleepMs(250)

	// At this point, 11 and 10 should be replicated everywhere; 21 won't be.
	h.CheckNotCommitted([]byte{21})
	h.CheckCommittedN([]byte{11}, 3)
	h.CheckCommittedN([]byte{10}, 3)
}

func TestCrashAfterSubmit(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	// Wait for a leader to emerge, and submit a command - then immediately
	// crash; the leader should have no time to send an updated LeaderCommit
	// to followers. It doesn't have time to get back AE responses either, so
	// the leader itself won't send it on the commit channel.
	origLeaderId, _ := h.CheckSingleLeader()

	h.SubmitToServer(origLeaderId, []byte{5})
	sleepMs(1)
	h.CrashPeer(origLeaderId)

	// Make sure 5 is not committed when a new leader is elected. Leaders won't
	// commit commands from previous terms.
	sleepMs(10)
	h.CheckSingleLeader()
	sleepMs(300)
	h.CheckNotCommitted([]byte{5})

	// The old leader restarts. After a while, 5 is still not committed.
	h.RestartPeer(origLeaderId)
	sleepMs(150)
	newLeaderId, _ := h.CheckSingleLeader()
	h.CheckNotCommitted([]byte{5})

	// When we submit a new command, it will be submitted, and so will 5, because
	// it appears in everyone's logs.
	h.SubmitToServer(newLeaderId, []byte{6})
	sleepMs(100)
	h.CheckCommittedN([]byte{5}, 3)
	h.CheckCommittedN([]byte{6}, 3)
}

func TestDisconnectAfterSubmit(t *testing.T) {
	// Similar to TestCrashAfterSubmit, but the leader is disconnected - rather
	// than crashed - shortly after submitting the first command.
	h := NewHarness(t, 3)
	defer h.Shutdown()

	origLeaderId, _ := h.CheckSingleLeader() // Wait for a leader to emerge

	h.SubmitToServer(origLeaderId, []byte{5})
	sleepMs(1)
	h.DisconnectPeer(origLeaderId)

	// Make sure 5 is not committed when a new leader is elected. Leaders won't
	// commit commands from previous terms.
	sleepMs(10)
	h.CheckSingleLeader()
	sleepMs(300)
	h.CheckNotCommitted([]byte{5})

	h.ReconnectPeer(origLeaderId)
	sleepMs(150)
	newLeaderId, _ := h.CheckSingleLeader()
	h.CheckNotCommitted([]byte{5})

	// When we submit a new command, it will be submitted, and so will 5, because
	// it appears in everyone's logs.
	h.SubmitToServer(newLeaderId, []byte{6})
	sleepMs(100)

	h.CheckCommittedN([]byte{5}, 3)

	h.CheckCommittedN([]byte{6}, 3)
}

func TestBug_StartElectionMissingPersist(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	// Wait for a leader to be elected and pick a non-leader to disconnect.
	leaderId, _ := h.CheckSingleLeader()
	victim := (leaderId + 1) % 3

	h.DisconnectPeer(victim)

	// Give it enough time to run a few elections (each bumps currentTerm).
	time.Sleep(1200 * time.Millisecond)

	// Read the victim's in-memory term and persisted term.
	cm := h.cluster[victim].cm
	cm.mu.Lock()
	inMemoryTerm := cm.currentTerm
	cm.mu.Unlock()

	persistedTerm := getPersistedTerm(h.storage[victim])

	t.Logf("server %d: in-memory term = %d, persisted term = %d", victim, inMemoryTerm, persistedTerm)

	if persistedTerm < inMemoryTerm {
		t.Errorf("persisted term (%d) is behind in-memory term (%d); "+
			"startElection is not persisting state", persistedTerm, inMemoryTerm)
	}
}

// A follower that receives becomeFollower with the same term it is already in
// must keep its votedFor intact. Resetting votedFor on a same-term transition
// would allow the node to vote twice in the same term, violating Raft's
// vote-once-per-term safety property.
func TestBecomeFollowerSameTermPreservesVotedFor(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	h.CheckSingleLeader()

	for i := 0; i < 3; i++ {
		cm := h.cluster[i].cm
		cm.mu.Lock()
		if cm.state == Follower && cm.votedFor >= 0 {
			savedVotedFor := cm.votedFor
			savedTerm := cm.currentTerm

			cm.becomeFollower(savedTerm)

			if cm.votedFor != savedVotedFor {
				t.Errorf("becomeFollower(%d) reset votedFor from %d to %d on same-term transition",
					savedTerm, savedVotedFor, cm.votedFor)
			}
			cm.mu.Unlock()
			return
		}
		cm.mu.Unlock()
	}
	t.Fatal("no follower with votedFor >= 0 found")
}

// A follower that transitions to a higher term must reset votedFor to -1,
// so it is free to vote in the new term. Without this reset, the node would
// refuse all vote requests in the new term, potentially preventing leader
// election.
func TestBecomeFollowerHigherTermResetsVotedFor(t *testing.T) {
	h := NewHarness(t, 3)
	defer h.Shutdown()

	h.CheckSingleLeader()

	for i := 0; i < 3; i++ {
		cm := h.cluster[i].cm
		cm.mu.Lock()
		if cm.state == Follower && cm.votedFor >= 0 {
			savedTerm := cm.currentTerm

			cm.becomeFollower(savedTerm + 1)

			if cm.votedFor != -1 {
				t.Errorf("becomeFollower(%d) did not reset votedFor (got %d, want -1)",
					savedTerm+1, cm.votedFor)
			}
			cm.mu.Unlock()
			return
		}
		cm.mu.Unlock()
	}
	t.Fatal("no follower with votedFor >= 0 found")
}

// After multiple leader changes, reconnected nodes with stale terms must not
// disrupt the cluster. This tests that a formerly-partitioned leader and a
// second leader can rejoin without causing a split-brain or election loop.
func TestStaleVoteReplyIgnored(t *testing.T) {
	h := NewHarness(t, 5)
	defer h.Shutdown()

	origLeaderId, origTerm := h.CheckSingleLeader()

	h.DisconnectPeer(origLeaderId)
	sleepMs(450)

	newLeaderId, newTerm := h.CheckSingleLeader()
	if newTerm <= origTerm {
		t.Fatalf("expected newTerm > origTerm, got %d <= %d", newTerm, origTerm)
	}

	h.DisconnectPeer(newLeaderId)
	sleepMs(450)

	h.ReconnectPeer(origLeaderId)
	h.ReconnectPeer(newLeaderId)
	sleepMs(450)

	h.CheckSingleLeader()
}

// Stress test: repeatedly partition the current leader and verify that the
// cluster always converges to exactly one leader after each disruption.
func TestElectionSafetyStress(t *testing.T) {
	h := NewHarness(t, 5)
	defer h.Shutdown()

	for cycle := 0; cycle < 8; cycle++ {
		leaderId, _ := h.CheckSingleLeader()
		h.DisconnectPeer(leaderId)
		sleepMs(350)

		h.CheckSingleLeader()

		h.ReconnectPeer(leaderId)
		sleepMs(150)
	}

	time.Sleep(300 * time.Millisecond)
	h.CheckSingleLeader()
}

// getPersistedTerm reads currentTerm from the given storage (same encoding as
// persistToStorage).
func getPersistedTerm(storage Storage) int {
	data, found := storage.Get("currentTerm")
	if !found {
		return 0
	}
	var term int
	d := gob.NewDecoder(bytes.NewBuffer(data))
	if err := d.Decode(&term); err != nil {
		return 0
	}
	return term
}

// Benchmark the time it takes for a leader to be elected in a cluster of 5.
// Within a perfect network.
func BenchmarkElection(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		h := NewHarness(b, 5)

		b.StartTimer()
		h.CheckSingleLeader()

		h.Shutdown()
	}
}

func BenchmarkLeaderCrashReelection(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		h := NewHarness(b, 5)
		origLeaderId, origTerm := h.CheckSingleLeader()

		leaderId, _ := h.CheckSingleLeader()
		h.DisconnectPeer(leaderId)
		b.StartTimer()

		newLeaderId, newTerm := h.CheckSingleLeader()
		if newLeaderId == origLeaderId {
			b.Errorf("want new leader to be different from orig leader")
		}
		if newTerm <= origTerm {
			b.Errorf("want newTerm <= origTerm, got %d and %d", newTerm, origTerm)
		}

		log.Printf("Old leader term: %d", origLeaderId)
		log.Printf("newLeaderId: %d", newLeaderId)
		h.Shutdown()
	}

}

func BenchmarkStaleNodeRecover(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		h := NewHarness(b, 5)
		origLeaderId, _ := h.CheckSingleLeader()
		sleepMs(650)

		stalePeerId := (origLeaderId + 1) % h.n
		h.DisconnectPeer(stalePeerId)
		sleepMs(250)

		values := [][]byte{{0}, {1}, {2}, {3}, {4}, {5}, {6}, {7}, {8}, {9}}
		for i := range values {
			h.SubmitToServer(origLeaderId, values[i])
		}
		sleepMs(650)
		h.CheckCommitted(values[len(values)-1], -1)
		sleepMs(650)

		b.StartTimer()
		h.ReconnectPeer(stalePeerId)

		for {
			nc, _ := h.CheckCommitted(values[len(values)-1], stalePeerId)
			if nc == h.n {
				break
			}

			time.Sleep(5 * time.Millisecond)
		}

		h.Shutdown()
	}
}

func BenchmarkReplicationThroughput(b *testing.B) {
	// Define the combinations we want to test
	payloadSizes := []int{16, 256, 500}
	batchSizes := []int{5, 10}

	for _, pSize := range payloadSizes {
		for _, bSize := range batchSizes {

			benchName := fmt.Sprintf("Payload=%dB/Batch=%d", pSize, bSize)
			b.Run(benchName, func(b *testing.B) {

				b.StopTimer()
				h := NewHarness(b, 5)
				leaderId, _ := h.CheckSingleLeader()
				sleepMs(650)

				// Tell Go how many bytes are processed per operation to get MB/s in output
				b.SetBytes(int64(pSize))

				b.StartTimer()

				for i := 0; i < b.N; i += bSize {
					var lastCmd []byte

					for j := 0; j < bSize; j++ {
						cmdId := i + j
						if cmdId >= b.N {
							break
						}

						payload := make([]byte, pSize)
						if pSize >= 8 {
							binary.BigEndian.PutUint64(payload, uint64(cmdId))
						} else {
							payload[0] = byte(cmdId)
						}

						h.SubmitToServer(leaderId, payload)
						lastCmd = payload
					}

					if lastCmd != nil {
						waitForCommit(h, lastCmd)
					}
				}

				b.StopTimer()
				h.Shutdown()
			})
		}
	}
}

// waitForCommit polls the harness safely until the command is found.
// Note: We avoid using your CheckCommitted directly in the polling loop
// because if the command isn't found yet, your CheckCommitted calls h.t.Errorf and fails the test.
func waitForCommit(h *Harness, cmd []byte) {
	for {
		// We lock, check the leader's commits manually to avoid test failure spam
		h.mu.Lock()
		found := false
		for _, c := range h.commits {
			for _, entry := range c {
				if bytes.Equal(entry.Command.([]byte), cmd) {
					found = true
					break
				}
			}
			if found {
				break
			}
		}
		h.mu.Unlock()

		if found {
			return
		}

		sleepMs(300) // yield to allow Raft to process
	}
}

func BenchmarkNetworkPartition(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		h := NewHarness(b, 5)
		leaderId, _ := h.CheckSingleLeader()
		h.DisconnectPeer(leaderId)
		sleepMs(250)

		partitionWrites := [][]byte{{2}, {3}, {4}, {5}}
		for i := range partitionWrites {
			h.SubmitToServer(leaderId, partitionWrites[i])
		}

		newLeaderId, _ := h.CheckSingleLeader()

		actualWrites := [][]byte{{6}, {7}, {8}, {9}}
		for i := range actualWrites {
			h.SubmitToServer(newLeaderId, actualWrites[i])
		}
		sleepMs(650)
		h.CheckCommitted(actualWrites[len(actualWrites)-1], -1)
		sleepMs(650)

		b.StartTimer()
		h.ReconnectPeer(leaderId)

		for {
			nc, _ := h.CheckCommitted(actualWrites[len(actualWrites)-1], leaderId)
			if nc == h.n {
				break
			}

			sleepMs(100)
		}
		h.Shutdown()
		sleepMs(100)
	}

}

func BenchmarkConcurrentScaling(b *testing.B) {
	// 1. Setup the cluster
	b.StopTimer()
	h := NewHarness(b, 5)
	leaderId, _ := h.CheckSingleLeader()

	// We are testing 16-byte payloads
	b.SetBytes(16)

	// Use an atomic counter to ensure every concurrent client
	// generates a mathematically unique command ID.
	var opCounter uint64

	b.StartTimer()

	// b.RunParallel automatically spawns multiple goroutines and
	// divides the b.N iterations among them.
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// Thread-safe unique ID generation
			id := atomic.AddUint64(&opCounter, 1)

			payload := make([]byte, 16)
			binary.BigEndian.PutUint64(payload, id)

			// Client submits command
			h.SubmitToServer(leaderId, payload)

			// Client blocks until consensus is reached (Latency measurement)
			waitForCommit(h, payload)
		}
	})

	b.StopTimer()
	h.Shutdown()
}
