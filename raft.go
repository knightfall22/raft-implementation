package raft

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	api "github.com/knightfall22/raft-implementation/api/v1"
)

const DebugCM = 1

type CMState int

const (
	Follower CMState = iota
	Candidate
	Leader
	Dead
)

func (c CMState) String() string {
	switch c {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	case Dead:
		return "Dead"
	default:
		panic("unreachable")
	}
}

type ConsensusModule struct {
	//given the fact that this data-structure is shared. A mutex is used to prevent race conditions
	mu sync.RWMutex

	//id is the id of the sever attached to the CM
	id int

	//contains IDs of peers seen in the cluster
	peerIDs []int

	//This is a reference to the server CM is under.
	//We use this to make RPC calls
	server *Server

	// Persistent Raft state on all servers
	currentTerm int
	votedFor    int
	//Todo: Replace with stable store
	log []api.LogEntry

	// Volatile Raft state on all servers
	state              CMState
	electionResetEvent time.Time
}

// NewConsensusModule creates a new CM with the given ID, list of peer IDs and
// server. The ready channel signals the CM that all peers are connected and
// it's safe to start its state machine.
func NewConsensusModule(id int, peerIDs []int, server *Server, ready <-chan struct{}) *ConsensusModule {
	cm := new(ConsensusModule)
	cm.id = id
	cm.peerIDs = peerIDs
	cm.server = server
	cm.votedFor = -1

	go func() {
		<-ready

		cm.mu.Lock()
		cm.electionResetEvent = time.Now()
		cm.mu.Unlock()

		cm.runElectionTimer()
	}()

	return cm
}

// Report reports the state of this CM.
func (cm *ConsensusModule) Report() (id, term int, isLeader bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.id, cm.currentTerm, cm.state == Leader
}

// Stop stops this CM, cleaning up its state. This method returns quickly, but
// it may take a bit of time (up to ~election timeout) for all goroutines to
// exit.
func (cm *ConsensusModule) Stop() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.state = Dead
	cm.dlog("becomes dead")
}

// runElectionTimer implements an election timer. It should be launched whenever
// we want to start a timer towards becoming a candidate in a new election.
//
// This function is blocking and should be launched in a separate goroutine;
// it's designed to work for a single (one-shot) election timer, as it exits
// whenever the CM state changes from follower/candidate or the term changes.
func (cm *ConsensusModule) runElectionTimer() {
	timeoutDuration := cm.electionTimeout()

	cm.mu.RLock()
	termStarted := cm.currentTerm
	cm.mu.RUnlock()
	cm.dlog("election timer started (%v), term=%d", timeoutDuration, termStarted)

	// This loops until either:
	// - we discover the election timer is no longer needed, or
	// - the election timer expires and this CM becomes a candidate
	// In a follower, this typically keeps running in the background for the
	// duration of the CM's lifetime.
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		<-ticker.C

		cm.mu.Lock()
		if cm.state != Follower && cm.state != Candidate {
			cm.dlog("in election timer state=%s, bailing out", cm.state)
			cm.mu.Unlock()
			return
		}

		if termStarted != cm.currentTerm {
			cm.dlog("in election timer term changed from %d to %d, bailing out", termStarted, cm.currentTerm)
			cm.mu.Unlock()
			return
		}

		// Start an election if we haven't heard from a leader or haven't voted for
		// someone for the duration of the timeout.
		if elasped := time.Since(cm.electionResetEvent); elasped >= timeoutDuration {
			cm.startElection()
			cm.mu.Unlock()
			return
		}

		cm.mu.Unlock()
	}
}

// startElection starts a new election with this CM as a candidate.
// cm.mu has to be locked
func (cm *ConsensusModule) startElection() {
	cm.currentTerm += 1
	cm.state = Candidate
	cm.votedFor = cm.id
	savedCurrentTerm := cm.currentTerm
	cm.electionResetEvent = time.Now()
	cm.dlog("becomes Candidate (currentTerm=%d); log=%v", savedCurrentTerm, cm.log)

	votesReceived := 1
	// Send RequestVote RPCs to all other servers concurrently.
	for _, peerID := range cm.peerIDs {
		go func() {
			args := &api.RequestVoteArgs{
				Term:        int64(savedCurrentTerm),
				CandidateID: int64(cm.id),
			}

			cm.dlog("sending RequestVote to %d: %+v", peerID, args)
			reply, err := cm.server.CallRequestVote(peerID, args)
			if err == nil {
				cm.mu.Lock()
				defer cm.mu.Unlock()
				cm.dlog("received RequestVoteReply %+v", reply)

				if cm.state != Candidate {
					cm.dlog("while waiting for reply, state = %v", cm.state)
					return
				}

				if reply.Term > int64(savedCurrentTerm) {
					cm.dlog("term out of date in RequestVoteReply")
					cm.becomeFollower(int(reply.Term))
					return
				} else if reply.Term == int64(savedCurrentTerm) {
					votesReceived++
					if votesReceived*2 > len(cm.peerIDs)+1 {
						cm.dlog("wins election with %d votes", votesReceived)
						cm.startLeader()
						return
					}
				}
			}
		}()

	}

	// Run another election timer, in case this election is not successful.
	go cm.runElectionTimer()
}

// startLeader switches cm into a leader state and begins process of heartbeats.
// Expects cm.mu to be locked.
func (cm *ConsensusModule) startLeader() {
	cm.state = Leader
	cm.dlog("becomes Leader; term=%d, log=%v", cm.currentTerm, cm.log)

	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()

		for {
			cm.leaderSendHeartBeats()
			<-ticker.C

			cm.mu.RLock()
			if cm.state != Leader {
				cm.mu.RUnlock()
				return
			}
			cm.mu.RUnlock()

		}
	}()
}

// leaderSendHeartbeats sends a round of heartbeats to all peers, collects their
// replies and adjusts cm's state.
func (cm *ConsensusModule) leaderSendHeartBeats() {
	cm.mu.RLock()
	if cm.state != Leader {
		cm.mu.RUnlock()
		return
	}
	savedCurrentTerm := cm.currentTerm
	cm.mu.RUnlock()

	for _, peerID := range cm.peerIDs {
		args := &api.AppendEntriesArgs{
			Term:     int64(savedCurrentTerm),
			LeaderID: int64(cm.id),
		}

		go func() {
			cm.dlog("sending AppendEntries to %v: ni=%d, args=%+v", peerID, 0, args)
			reply, err := cm.server.CallAppendEntries(peerID, args)
			if err == nil {
				cm.mu.Lock()
				defer cm.mu.Unlock()

				if reply.Term > int64(savedCurrentTerm) {
					cm.dlog("term out of date in heartbeat reply")
					cm.becomeFollower(int(args.Term))
					return
				}
			}

		}()
	}

}

// electionTimeout generates a pseudo-random election timeout duration.
func (cm *ConsensusModule) electionTimeout() time.Duration {
	return time.Duration(150+rand.Intn(150)) * time.Millisecond
}

func (cm *ConsensusModule) dlog(format string, args ...any) {
	if DebugCM > 0 {
		format = fmt.Sprintf("[%d]", cm.id) + format
		log.Printf(format, args...)
	}
}

func (cm *ConsensusModule) RequestVote(ctx context.Context, args *api.RequestVoteArgs) (*api.RequestVoteReply, error) {
	var reply api.RequestVoteReply
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.state == Dead {
		return nil, nil
	}

	cm.dlog("RequestVote: %+v [currentTerm=%d, votedFor=%d]", args, cm.currentTerm, cm.votedFor)

	if args.Term > int64(cm.currentTerm) {
		cm.dlog("... term out of date in RequestVote")
		cm.becomeFollower(int(args.Term))
	}

	if args.Term == int64(cm.currentTerm) &&
		(cm.votedFor == -1 || cm.votedFor == int(args.CandidateID)) {
		reply.VoteGranted = true
		reply.Term = args.Term
		cm.electionResetEvent = time.Now()
	} else {
		reply.VoteGranted = false
	}

	reply.Term = int64(cm.currentTerm)
	cm.dlog("... RequestVote reply: %+v", &reply)
	return &reply, nil
}

func (cm *ConsensusModule) AppendEntries(ctx context.Context, args *api.AppendEntriesArgs) (*api.AppendEntriesReply, error) {

	var reply api.AppendEntriesReply

	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.state == Dead {
		return nil, nil
	}
	cm.dlog("AppendEntries: %+v", args)

	if args.Term > int64(cm.currentTerm) {
		cm.dlog("... term out of date in AppendEntries")
		cm.becomeFollower(int(args.Term))
	}

	reply.Success = false
	if args.Term == int64(cm.currentTerm) {
		if cm.state != Follower {
			cm.becomeFollower(int(args.Term))
		}
		cm.electionResetEvent = time.Now()
		reply.Success = true
	}

	reply.Term = int64(cm.currentTerm)
	cm.dlog("AppendEntries reply: %+v", &reply)
	return &reply, nil
}

// becomeFollower makes cm a follower and resets its state.
// Expects cm.mu to be locked.
func (cm *ConsensusModule) becomeFollower(term int) {
	cm.dlog("becomes Follower with term=%d; log=%v", term, cm.log)
	cm.currentTerm = term
	cm.votedFor = -1
	cm.state = Follower

	//Remember that because our node changes it's state it exits the previous "runElectionTimer".
	// We start a new "runElectionTimer"
	go cm.runElectionTimer()
}
