package raft

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"sync"
	"time"

	api "github.com/knightfall22/raft-implementation/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Server struct {
	mu sync.RWMutex

	serverID int
	peerIDs  []int

	cm        *ConsensusModule
	rpcProxy  *RPCProxy
	rpcServer *grpc.Server

	listener net.Listener

	storage Storage

	peerClients      map[int]api.RaftClient
	peerClientsConns map[int]*grpc.ClientConn

	commitCh chan<- CommitEntry

	ready <-chan struct{}
	quit  chan struct{}
	wg    sync.WaitGroup
}

func NewServer(serverId int, peerIds []int, ready <-chan struct{}, commitCh chan<- CommitEntry, storage Storage) *Server {
	s := new(Server)
	s.serverID = serverId
	s.peerIDs = peerIds
	s.peerClientsConns = make(map[int]*grpc.ClientConn)
	s.peerClients = make(map[int]api.RaftClient)
	s.ready = ready
	s.commitCh = commitCh
	s.quit = make(chan struct{})
	s.storage = storage
	return s
}

func (s *Server) Serve() {
	s.mu.Lock()
	s.cm = NewConsensusModule(s.serverID, s.peerIDs, s, s.storage, s.ready, s.commitCh)

	//Idea: Consider adding tracability
	s.rpcServer = grpc.NewServer()
	s.rpcProxy = &RPCProxy{cm: s.cm}
	api.RegisterRaftServer(s.rpcServer, s.rpcProxy)

	var err error
	s.listener, err = net.Listen("tcp", ":0")
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("[%v] listening at %s", s.serverID, s.listener.Addr())
	s.mu.Unlock()

	s.wg.Go(func() {
		if err := s.rpcServer.Serve(s.listener); err != nil {
			select {
			case <-s.quit:
				log.Printf("[%v] has exited", s.serverID)
				return
			default:
				log.Fatalf("[%v] serve error: %v", s.serverID, err)
				return
			}
		}
	})
}

func (s *Server) ConnectToPeer(peerID int, addr net.Addr) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.peerClients[peerID] == nil {
		client, err := grpc.NewClient(
			addr.String(),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			return err
		}

		s.peerClientsConns[peerID] = client
		s.peerClients[peerID] = api.NewRaftClient(client)
	}
	return nil
}

// CallRequestVote sends a RequestVote RPC to a specific peer.
func (s *Server) CallRequestVote(peerID int, args *api.RequestVoteArgs) (*api.RequestVoteReply, error) {
	s.mu.RLock()
	client := s.peerClients[peerID]
	s.mu.RUnlock()

	if client == nil {
		return nil, fmt.Errorf("no active connection to peer %d", peerID)
	}

	//Warning: timeout might be a bit to long
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*1)
	defer cancel()

	reply, err := client.RequestVote(ctx, args)
	if err != nil {
		return nil, err
	}

	return reply, nil
}

// CallAppendEntries sends a AppendEntries RPC to a specific peer.
func (s *Server) CallAppendEntries(peerID int, args *api.AppendEntriesArgs) (*api.AppendEntriesReply, error) {
	s.mu.RLock()
	client := s.peerClients[peerID]
	s.mu.RUnlock()

	if client == nil {
		return nil, fmt.Errorf("no active connection to peer %d", peerID)
	}

	//Warning: timeout might be a bit to long
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*1)
	defer cancel()

	reply, err := client.AppendEntries(ctx, args)
	if err != nil {
		return nil, err
	}

	return reply, nil
}

// DisconnectPeer disconnects this server from the peer identified by peerId.
func (s *Server) Disconnect(peerID int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.peerClients[peerID] != nil {
		err := s.peerClientsConns[peerID].Close()
		s.peerClients[peerID] = nil
		s.peerClientsConns[peerID] = nil
		return err
	}

	return nil
}

func (s *Server) DisconnectAll() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, peerID := range s.peerIDs {
		if s.peerClients[peerID] != nil {
			err := s.peerClientsConns[peerID].Close()
			if err != nil {
				log.Printf("[%v] failed to close but dropping from list", peerID)
			}
			s.peerClients[peerID] = nil
			s.peerClientsConns[peerID] = nil
		}
	}

	return nil
}

// Shutdown closes the server and waits for it to shut down properly.
func (s *Server) Shutdown() {
	s.cm.Stop()
	close(s.quit)
	s.listener.Close()
	s.wg.Wait()
}

func (s *Server) GetListenerAddr() net.Addr {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.listener.Addr()
}

// RPCProxy is a trivial pass-thru proxy type for ConsensusModules's RPC methods.
// It's useful for:
//   - Simulating a small delay in RPC transmission.
//   - Avoiding running into https://github.com/golang/go/issues/19957
//   - Simulating possible unreliable connections by delaying some messages
//     significantly and dropping others when RAFT_UNRELIABLE_RPC is set.
type RPCProxy struct {
	api.UnimplementedRaftServer
	cm *ConsensusModule
}

func (rpp *RPCProxy) RequestVote(ctx context.Context, args *api.RequestVoteArgs) (reply *api.RequestVoteReply, err error) {
	if len(os.Getenv("RAFT_UNRELIABLE_RPC")) > 0 {
		dice := rand.Intn(10)
		if dice == 9 {
			rpp.cm.dlog("drop RequestVote")
			return nil, fmt.Errorf("RPC failed")
		} else if dice == 8 {
			rpp.cm.dlog("delay RequestVote")
			time.Sleep(75 * time.Millisecond)
		}
	} else {
		time.Sleep(time.Duration(1+rand.Intn(5)) * time.Millisecond)
	}
	return rpp.cm.RequestVote(ctx, args)
}

func (rpp *RPCProxy) AppendEntries(ctx context.Context, args *api.AppendEntriesArgs) (reply *api.AppendEntriesReply, err error) {
	if len(os.Getenv("RAFT_UNRELIABLE_RPC")) > 0 {
		dice := rand.Intn(10)
		if dice == 9 {
			rpp.cm.dlog("drop AppendEntries")
			return nil, fmt.Errorf("RPC failed")
		} else if dice == 8 {
			rpp.cm.dlog("delay AppendEntries")
			time.Sleep(75 * time.Millisecond)
		}
	} else {
		time.Sleep(time.Duration(1+rand.Intn(5)) * time.Millisecond)
	}
	return rpp.cm.AppendEntries(ctx, args)
}
