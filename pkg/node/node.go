package node

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Rishikesh01/gaft/pkg/persistence"
	"github.com/Rishikesh01/gaft/pkg/rafttypes"
	"go.uber.org/zap"
)

type NodeRole string

const (
	RoleLeader    NodeRole = "Leader"
	RoleCandidate NodeRole = "Candidate"
	RoleFollower  NodeRole = "Follower"
	RoleLearner   NodeRole = "Learner"
)

type ClusterNode struct {
	mu sync.Mutex
	// identity of the node
	nodeName string
	// name and address
	currentRole    atomic.Pointer[NodeRole]
	clusterManager *clusterMemberManager

	leaderName  atomic.Value
	currentTerm atomic.Int64

	heartBeatTimeout time.Duration

	lastAppliedIndex    int64
	lastCommittedIndex  atomic.Int64
	commitIndexAdvanced chan struct{}

	nextIndexs atomic.Int64
	// member name
	votedFor atomic.Value
	log      zap.SugaredLogger

	transport     Transport
	snapshot      Snapshot
	persist       persistence.Persistence
	snapshotIndex atomic.Int64
	ctx           context.Context
	cancel        context.CancelFunc
	app           Application

	writeTimeout time.Duration
	heartBeat    time.Duration

	electionTimer *time.Timer

	proposalChan chan proposalReq
}

func NewClusterNode(ctx context.Context, app Application, nodeName string, log zap.SugaredLogger, writeTimeout time.Duration, heartBeat time.Duration) *ClusterNode {
	childCtx, cancel := context.WithCancel(ctx)
	node := &ClusterNode{log: log, nodeName: nodeName, commitIndexAdvanced: make(chan struct{}, 1), ctx: childCtx, cancel: cancel}
	node.nextIndexs.Store(1)
	node.currentRole.Store(new(RoleLearner))
	node.votedFor.Store("")
	node.leaderName.Store("")
	node.writeTimeout = writeTimeout
	node.heartBeat = heartBeat
	node.app = app

	node.proposalChan = make(chan proposalReq, 1)

	return node
}

func BootStrapCluster(ctx context.Context, app Application, nodeName string, log zap.SugaredLogger, clusterMember map[string]string, writeTimeout time.Duration, heartBeat time.Duration, maxLogs int) *ClusterNode {
	node := NewClusterNode(ctx, app, nodeName, log, writeTimeout, heartBeat)
	node.clusterManager = NewClusterMemberManager(clusterMember)
	return node
}

func (c *ClusterNode) Run() {
	c.electionTimer = time.NewTimer(c.randomizedElectionTimerDuration())
	defer c.electionTimer.Stop()
	go c.applyLoop()
	var leader *leaderMode
	for {
		select {
		case <-c.ctx.Done():
			return
		default:
			switch *c.currentRole.Load() {
			case RoleLeader:
				leader.run()
			case RoleCandidate:
				leaderConstuctionData, err := newCandidate(c).RequestVoteFromPeers()
				if err == nil {
					leader = newLeader(c, leaderConstuctionData)
				}
				if err != nil && !errors.Is(err, ErrCannotCampain) && !errors.Is(err, ErrElectionNotWon) && !errors.Is(err, context.Canceled) {
					c.log.Panic("campaign failed", zap.Error(err))
				}
			case RoleLearner:
				c.RunLearner()
			default:
				c.RunFollower()
			}
		}
	}
}

func (c *ClusterNode) RunLearner() {
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.electionTimer.C:
			c.electionTimer.Reset(c.randomizedElectionTimerDuration())
			return
		case rpc := <-c.transport.Receiver():
			c.processRPC(rpc)
		case p := <-c.proposalChan:
			c.rejectProposal(p)
		}
	}
}

func (c *ClusterNode) RunFollower() {
	c.electionTimer.Reset(c.randomizedElectionTimerDuration())
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.electionTimer.C:
			c.electionTimer.Reset(c.randomizedElectionTimerDuration())
			c.currentRole.Store(new(RoleCandidate))
			return
		case rpc := <-c.transport.Receiver():
			c.processRPC(rpc)
		case p := <-c.proposalChan:
			c.rejectProposal(p)
		}
	}
}

func (c *ClusterNode) processRPC(rpc rafttypes.RPC) {
	if rpc.AppendEntries != nil {
		reply, err := c.AppendEntries(*rpc.AppendEntries)
		rpc.Reply <- rafttypes.RPCReply{AppendEntries: reply, Err: err}
		if rpc.AppendEntries.Term >= c.currentTerm.Load() {
			c.electionTimer.Reset(c.randomizedElectionTimerDuration())
		}
	}
	if rpc.RequestVote != nil {
		reply, err := c.RequestVote(*rpc.RequestVote)
		rpc.Reply <- rafttypes.RPCReply{RequestVote: reply, Err: err}
		if err == nil && reply.Voted {
			c.electionTimer.Reset(c.randomizedElectionTimerDuration())
		}
	}
}

func (c *ClusterNode) ProposeEntry(log [][]byte) *ProposalRsp {
	if len(log) == 0 {
		return &ProposalRsp{Err: ErrEmptyProposal}
	}
	if *c.currentRole.Load() != RoleLeader {
		return &ProposalRsp{
			LeaderAddr: c.leaderAddr(),
			Err:        ErrCurrentRoleNotLeader,
			Promise:    nil,
		}
	}
	req := proposalReq{
		proposalType: rafttypes.LogTypeApplication,
		data:         log,
		rsp:          make(chan ProposalRsp, 1),
	}
	select {
	case c.proposalChan <- req:
	case <-c.ctx.Done():
		return &ProposalRsp{Err: c.ctx.Err()}
	}
	select {
	case rsp := <-req.rsp:
		return &rsp
	case <-c.ctx.Done():
		return &ProposalRsp{Err: c.ctx.Err()}
	}
}

func (c *ClusterNode) ProposeEntryClusterResize(log []byte) *ProposalRsp {
	if len(log) == 0 {
		return &ProposalRsp{Err: ErrEmptyProposal}
	}
	if *c.currentRole.Load() != RoleLeader {
		return &ProposalRsp{
			LeaderAddr: c.leaderAddr(),
			Err:        ErrCurrentRoleNotLeader,
			Promise:    nil,
		}
	}
	req := proposalReq{
		proposalType: rafttypes.LogTypeRaftCluster,
		data:         [][]byte{log},
		rsp:          make(chan ProposalRsp, 1),
	}
	select {
	case c.proposalChan <- req:
	case <-c.ctx.Done():
		return &ProposalRsp{Err: c.ctx.Err()}
	}
	select {
	case rsp := <-req.rsp:
		return &rsp
	case <-c.ctx.Done():
		return &ProposalRsp{Err: c.ctx.Err()}
	}
}

func (c *ClusterNode) rejectProposal(p proposalReq) {
	p.rsp <- ProposalRsp{
		LeaderAddr: c.leaderAddr(),
		Err:        ErrCurrentRoleNotLeader,
	}
}

func (c *ClusterNode) leaderAddr() string {
	return c.clusterManager.getIP(c.leaderName.Load().(string))
}

func (c *ClusterNode) randomizedElectionTimerDuration() time.Duration {
	return c.heartBeatTimeout + (time.Duration(rand.IntN(100)) * time.Millisecond)
}
