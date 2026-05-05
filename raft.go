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

// CommitEntry is the data reported by Raft to the commit channel. Each commit
// entry notifies the client that consensus was reached on a command and it can
// be applied to the client's state machine.
type CommitEntry struct {
	// Command is the client command being committed.
	Command any

	// Index is the log index at which the client command is committed.
	Index int

	// Term is the Raft term at which the client command is committed.
	Term int
}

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

	// commitChan is the channel where this CM is going to report committed log
	// entries. It's passed in by the client during construction.
	commitChan chan<- CommitEntry

	// newCommitReadyChan is an internal notification channel used by goroutines
	// that commit new entries to the log to notify that these entries may be sent
	// on commitChan.
	newCommitReadyChan chan struct{}

	lastapplied int
	commitIndex int

	// Persistent Raft state on all servers
	currentTerm int
	votedFor    int
	//Todo: Replace with stable store
	log []*api.LogEntry

	// Volatile Raft state on all servers
	state              CMState
	electionResetEvent time.Time

	// Volatile Raft state on leaders
	nextIndex  map[int]int
	matchIndex map[int]int
}

// NewConsensusModule creates a new CM with the given ID, list of peer IDs and
// server. The ready channel signals the CM that all peers are connected and
// it's safe to start its state machine.
func NewConsensusModule(id int, peerIDs []int, server *Server, ready <-chan struct{}, commit chan<- CommitEntry) *ConsensusModule {
	cm := new(ConsensusModule)
	cm.id = id
	cm.peerIDs = peerIDs
	cm.server = server
	cm.votedFor = -1
	cm.commitIndex = -1
	cm.lastapplied = -1
	cm.commitChan = commit

	cm.matchIndex = make(map[int]int)
	cm.nextIndex = make(map[int]int)
	cm.newCommitReadyChan = make(chan struct{}, 16)

	go func() {
		<-ready

		cm.mu.Lock()
		cm.electionResetEvent = time.Now()
		cm.mu.Unlock()

		cm.runElectionTimer()
	}()

	go cm.commitChanSender()

	return cm
}

// Report reports the state of this CM.
func (cm *ConsensusModule) Report() (id, term int, isLeader bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.id, cm.currentTerm, cm.state == Leader
}

// Submit submits a new command to the CM. This function doesn't block; clients
// read the commit channel passed in the constructor to be notified of new
// committed entries. It returns true iff this CM is the leader - in which case
// the command is accepted. If false is returned, the client will have to find
// a different CM to submit this command to.
func (cm *ConsensusModule) Submit(command any) bool {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	cm.dlog("Submit received by %v: %v", cm.state, command)
	if cm.state == Leader {
		cm.log = append(cm.log, &api.LogEntry{
			Command: command.([]byte),
			Term:    int64(cm.currentTerm),
		})
		cm.dlog("... log=%v", cm.log)
		return true
	}

	return false
}

// Stop stops this CM, cleaning up its state. This method returns quickly, but
// it may take a bit of time (up to ~election timeout) for all goroutines to
// exit.
func (cm *ConsensusModule) Stop() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.state = Dead
	cm.dlog("becomes dead")
	close(cm.newCommitReadyChan)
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
			cm.mu.RLock()
			savedLastLogIndex, savedLastLogTerm := cm.lastLogIndexAndTerm()
			cm.mu.RUnlock()

			args := &api.RequestVoteArgs{
				Term:         int64(savedCurrentTerm),
				CandidateID:  int64(cm.id),
				LastLogIndex: savedLastLogIndex,
				LastLogTerm:  savedLastLogTerm,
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
				} else if reply.Term == int64(savedCurrentTerm) && reply.VoteGranted {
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

// lastLogIndexAndTerm returns the last log index and the last log entry's term
// (or -1 if there's no log) for this server.
// Expects cm.mu to be locked.
func (cm *ConsensusModule) lastLogIndexAndTerm() (int64, int64) {
	if len(cm.log) > 0 {
		lastIndex := int64(len(cm.log) - 1)
		return lastIndex, cm.log[lastIndex].Term
	} else {
		return -1, -1
	}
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
		go func() {
			cm.mu.Lock()
			ni := cm.nextIndex[peerID]
			prevLogIndex := ni - 1
			prevLogTerm := -1

			if prevLogIndex >= 0 {
				prevLogTerm = int(cm.log[prevLogIndex].Term)
			}
			entries := cm.log[ni:]

			args := &api.AppendEntriesArgs{
				Term:         int64(savedCurrentTerm),
				LeaderID:     int64(cm.id),
				PrevLogIndex: int64(prevLogIndex),
				PrevLogTerm:  int64(prevLogTerm),
				Entires:      entries,
				LeaderCommit: int64(cm.commitIndex),
			}
			cm.mu.Unlock()

			cm.dlog("sending AppendEntries to %v: ni=%d, args=%+v", peerID, 0, args)
			reply, err := cm.server.CallAppendEntries(peerID, args)
			if err != nil {
				cm.dlog("AppendEntries error: %v", err)
				return
			}

			cm.mu.Lock()
			defer cm.mu.Unlock()

			if reply.Term > int64(savedCurrentTerm) {
				cm.dlog("term out of date in heartbeat reply")
				cm.becomeFollower(int(args.Term))
				return
			}

			cm.dlog("This is an example: %v\n", err)
			if cm.state == Leader && int64(savedCurrentTerm) == reply.Term {
				if reply.Success {
					cm.nextIndex[peerID] = ni + len(entries)
					cm.matchIndex[peerID] = ni + len(entries) - 1
					cm.dlog("AppendEntries reply from %d success: nextIndex := %v, matchIndex := %v", peerID, cm.nextIndex, cm.matchIndex)

					savedCommitIndex := cm.commitIndex

					for i := cm.commitIndex + 1; i < len(cm.log); i++ {
						if cm.log[i].Term == int64(cm.currentTerm) {
							matchCount := 1
							for _, peerId := range cm.peerIDs {
								if cm.matchIndex[peerId] >= i {
									matchCount++
								}
							}

							if matchCount*2 > len(cm.peerIDs)+1 {
								cm.commitIndex = i
							}
						}
					}

					if cm.commitIndex != savedCommitIndex {
						cm.dlog("leader sets commitIndex := %d", cm.commitIndex)
						cm.newCommitReadyChan <- struct{}{}
					}
				} else {
					cm.nextIndex[peerID] = ni - 1
					cm.dlog("AppendEntries reply from %d !success: nextIndex := %d", peerID, ni-1)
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

// commitChanSender is responsible for sending committed entries on
// cm.commitChan. It watches newCommitReadyChan for notifications and calculates
// which new entries are ready to be sent. This method should run in a separate
// background goroutine; cm.commitChan may be buffered and will limit how fast
// the client consumes new committed entries. Returns when newCommitReadyChan is
// closed.
func (cm *ConsensusModule) commitChanSender() {
	for range cm.newCommitReadyChan {
		log.Println("HRRRR")
		// Find which entries we have to apply.
		cm.mu.Lock()

		savedTerm := cm.currentTerm
		saveLastApplied := cm.lastapplied

		var entries []*api.LogEntry

		log.Printf("commit index: %d, commit last applied: %d", cm.commitIndex, cm.lastapplied)
		if cm.commitIndex > cm.lastapplied {
			// entries = cm.log[cm.lastapplied+1 : cm.commitIndex+1]
			for i := cm.lastapplied + 1; i <= cm.commitIndex; i++ {
				entries = append(entries, cm.log[i])
			}
			cm.lastapplied = cm.commitIndex
		}

		cm.mu.Unlock()
		for i, entry := range entries {
			cm.commitChan <- CommitEntry{
				Term:    savedTerm,
				Command: entry.Command,
				Index:   saveLastApplied + i + 1,
			}
		}
	}
	cm.dlog("commitChanSender done")
}

func (cm *ConsensusModule) RequestVote(ctx context.Context, args *api.RequestVoteArgs) (*api.RequestVoteReply, error) {
	var reply api.RequestVoteReply
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.state == Dead {
		return nil, nil
	}

	lastLogIndex, lastLogTerm := cm.lastLogIndexAndTerm()
	cm.dlog("RequestVote: %+v [currentTerm=%d, votedFor=%d, log index/term=(%d, %d)]", args, cm.currentTerm, cm.votedFor, lastLogIndex, lastLogTerm)

	if args.Term > int64(cm.currentTerm) {
		cm.dlog("... term out of date in RequestVote")
		cm.becomeFollower(int(args.Term))
	}

	if args.Term == int64(cm.currentTerm) &&
		(cm.votedFor == -1 || cm.votedFor == int(args.CandidateID)) &&
		(args.LastLogTerm > lastLogTerm ||
			(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)) {
		reply.VoteGranted = true
		// reply.Term = args.Term
		cm.votedFor = int(args.CandidateID)
		cm.electionResetEvent = time.Now()
	} else {
		reply.VoteGranted = false
	}

	reply.Term = int64(cm.currentTerm)
	cm.dlog("HHHHH %t\n", reply.VoteGranted)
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

		// Does our log contain an entry at PrevLogIndex whose term matches
		// PrevLogTerm? Note that in the extreme case of PrevLogIndex=-1 this is
		// vacuously true.
		if args.PrevLogIndex == -1 ||
			int(args.PrevLogIndex) < len(cm.log) && args.PrevLogTerm == cm.log[args.PrevLogIndex].Term {
			reply.Success = true

			// Find an insertion point - where there's a term mismatch between
			// the existing log starting at PrevLogIndex+1 and the new entries sent
			// in the RPC.
			logInsertIndex := int(args.PrevLogIndex + 1)
			newEntriesIndex := 0

			for {
				if logInsertIndex >= len(cm.log) || newEntriesIndex >= len(args.Entires) {
					break
				}

				if cm.log[logInsertIndex].Term != args.Entires[newEntriesIndex].Term {
					break
				}

				logInsertIndex++
				newEntriesIndex++
			}

			// At the end of this loop:
			// - logInsertIndex points at the end of the log, or an index where the
			//   term mismatches with an entry from the leader
			// - newEntriesIndex points at the end of Entries, or an index where the
			//   term mismatches with the corresponding log entry
			if newEntriesIndex < len(args.Entires) {
				cm.dlog("... inserting entries %v from index %d", args.Entires[newEntriesIndex:], logInsertIndex)
				cm.log = append(cm.log[:logInsertIndex], args.Entires[newEntriesIndex:]...)
				cm.dlog("... log is now: %v", cm.log)
			}

			// Set commit index.
			if args.LeaderCommit > int64(cm.commitIndex) {
				cm.commitIndex = min(int(args.LeaderCommit), len(cm.log)-1)
				cm.dlog("... setting commitIndex=%d", cm.commitIndex)
				cm.newCommitReadyChan <- struct{}{}
			}

		}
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
