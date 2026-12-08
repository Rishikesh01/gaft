package node

import (
	"context"
	"errors"
	"io"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/Rishikesh01/gaft/pkg/rafttypes"
	"go.uber.org/zap"
)

const inputEntriesCap = 20

var (
	ErrProposalTimeOut               = errors.New("proposal timeout, commit status unknown")
	ErrRaftCommitFailure             = errors.New("raft commit failure, commit status unknown")
	ErrInflightPropose               = errors.New("inflight propose")
	ErrProposalInputCapLimitExceeded = errors.New("proposal input cap limit exceeded")
	ErrCurrentRoleNotLeader          = errors.New("currently not a leader")
	ErrMembersCurrentTermHigher      = errors.New("term of cluster member is higer than leader")
	ErrAppendEntryMisMatch           = errors.New("append entry failed to successed due to mismatch")
	ErrResizeInProgress              = errors.New("an resize event is already in progress")
	ErrEmptyProposal                 = errors.New("proposal has no data")
)

type leaderMode struct {
	ctx                 context.Context
	cancel              context.CancelFunc
	higherTerm          chan int64
	proposalTimeout     time.Duration
	pulse               time.Duration
	waiters             []Waiter
	followerStateChange chan string
	followerStateMap    map[string]*followerState
	node                *ClusterNode
	leaderTerm          int64
	startIndex          int64
}

type Waiter struct {
	Index  int64
	Commit chan bool
}

func (w *Waiter) Wait(timeout time.Duration) (int64, error) {
	select {
	case ok := <-w.Commit:
		if !ok {
			return 0, ErrRaftCommitFailure
		}
		return w.Index, nil
	case <-time.After(timeout):
		return 0, ErrProposalTimeOut
	}
}

type followerState struct {
	newAppendEntry chan struct{}
	matchIndex     atomic.Int64
	ctx            context.Context
	cancel         context.CancelFunc
}

func (l *leaderMode) signalReplication() {
	for member := range l.followerStateMap {
		select {
		case <-l.ctx.Done():
			return
		case l.followerStateMap[member].newAppendEntry <- struct{}{}:
		default:
		}
	}
	l.matchIndex()
}

func (l *leaderMode) proposeClusterResize(input []byte) (appendLogEntriesLeaderRsp, error) {
	if *l.node.currentRole.Load() != RoleLeader {
		return appendLogEntriesLeaderRsp{}, ErrCurrentRoleNotLeader
	}

	if l.node.clusterManager.IsResizeInProgress() {
		return appendLogEntriesLeaderRsp{}, ErrResizeInProgress
	}

	waiter, err := l.appendLogs([][]byte{input}, rafttypes.LogTypeRaftCluster)
	if err != nil {
		return appendLogEntriesLeaderRsp{}, err
	}

	l.signalReplication()
	return appendLogEntriesLeaderRsp{
		promise: &waiter,
	}, nil
}

func (l *leaderMode) proposeLogEntry(inputs [][]byte) (appendLogEntriesLeaderRsp, error) {
	if *l.node.currentRole.Load() != RoleLeader {
		return appendLogEntriesLeaderRsp{}, ErrCurrentRoleNotLeader
	}

	if len(inputs) > inputEntriesCap {
		return appendLogEntriesLeaderRsp{}, ErrProposalInputCapLimitExceeded
	}

	waiter, err := l.appendLogs(inputs, rafttypes.LogTypeApplication)
	if err != nil {
		return appendLogEntriesLeaderRsp{}, err
	}

	l.signalReplication()

	return appendLogEntriesLeaderRsp{
		promise: &waiter,
	}, nil
}

func (l *leaderMode) processRPC(rpc rafttypes.RPC) {
	l.node.processRPC(rpc)
	if *l.node.currentRole.Load() != RoleLeader {
		l.cancel()
	}
}

func (l *leaderMode) followerStateManager(matchIndexSetFunc func(name string, f *followerState)) {
	members := l.node.clusterManager.GetClusterMembers().members
	for member := range members {
		if member == l.node.nodeName {
			continue
		}
		if _, ok := l.followerStateMap[member]; ok {
			continue
		}
		ctx, cancel := context.WithCancel(l.ctx)
		stateOfFollower := &followerState{
			newAppendEntry: make(chan struct{}, 1),
			ctx:            ctx,
			cancel:         cancel,
			matchIndex:     atomic.Int64{},
		}
		if matchIndexSetFunc != nil {
			matchIndexSetFunc(member, stateOfFollower)
		}
		l.followerStateMap[member] = stateOfFollower
		go l.replicationWorker(member, stateOfFollower, l.pulse)
		l.node.log.Info("spawned replication worker", zap.String("member", member))
	}

	for member, fs := range l.followerStateMap {
		if _, ok := members[member]; ok {
			continue
		}
		fs.cancel()
		delete(l.followerStateMap, member)
		l.node.log.Info("removed replication worker", zap.String("member", member))
	}
}

func (l *leaderMode) matchIndex() {
	clusterMembershipState := l.node.clusterManager.GetClusterMembers()

	oldSet := make([]int64, 0, clusterMembershipState.oldMembers)
	newSet := make([]int64, 0, clusterMembershipState.newMembers)

	selfState := clusterMembershipState.members[l.node.nodeName].state
	leaderIndex := l.node.nextIndexs.Load() - 1
	if selfState.inOldSet() {
		oldSet = append(oldSet, leaderIndex)
	}
	if selfState.inNewSet() {
		newSet = append(newSet, leaderIndex)
	}
	for member, state := range l.followerStateMap {
		if clusterMembershipState.members[member].state.inOldSet() {
			oldSet = append(oldSet, state.matchIndex.Load())
		}

		if clusterMembershipState.members[member].state.inNewSet() {
			newSet = append(newSet, state.matchIndex.Load())
		}
	}

	median := func(v []int64) int64 {
		if len(v) == 0 {
			return math.MaxInt64
		}
		slices.Sort(v)
		medianIndex := (len(v) - 1) / 2
		return v[medianIndex]
	}

	quromState := min(median(oldSet), median(newSet))
	if quromState <= l.node.lastCommittedIndex.Load() || quromState < l.startIndex {
		return
	}

	l.node.lastCommittedIndex.Store(quromState)
	select {
	case l.node.commitIndexAdvanced <- struct{}{}:
	default:
	}

	l.waiters = slices.DeleteFunc(l.waiters, func(w Waiter) bool {
		if quromState >= w.Index {
			w.Commit <- true
			return true
		}
		return false
	})
}

func (l *leaderMode) appendLogs(inputs [][]byte, logType string) (Waiter, error) {
	nextIndex := l.node.nextIndexs.Load()
	startIndex := nextIndex
	appendLogs := make([]*rafttypes.AppendLog, 0, len(inputs))
	for i := range inputs {
		appendLogs = append(appendLogs, &rafttypes.AppendLog{
			Index: nextIndex,
			Term:  l.leaderTerm,
			Data:  inputs[i],
			Type:  logType,
		})
		nextIndex++
	}
	if _, err := l.node.persist.Append(appendLogs...); err != nil {
		return Waiter{}, err
	}
	select {
	case <-l.ctx.Done():
		return Waiter{}, ErrRaftCommitFailure
	default:
		l.node.nextIndexs.CompareAndSwap(startIndex, nextIndex)
	}
	waiter := Waiter{
		Index:  nextIndex - 1,
		Commit: make(chan bool, 1),
	}

	l.waiters = append(l.waiters, waiter)

	return waiter, nil
}

func (l *leaderMode) replicationWorker(member string, followerState *followerState, pulse time.Duration) {
	beat := time.NewTicker(pulse)
	defer beat.Stop()
	for {
		select {
		case <-followerState.ctx.Done():
			return
		case <-beat.C:
			l.replicate(followerState, member)
		case <-followerState.newAppendEntry:
			l.replicate(followerState, member)
		}
	}
}

func (l *leaderMode) replicate(mp *followerState, member string) error {
	replicaMatchIndex := mp.matchIndex.Load()
	leadersNextIndex := l.node.nextIndexs.Load()
	leadersCommitedIndex := l.node.lastCommittedIndex.Load()
	clusterMembers := l.node.clusterManager.GetClusterMembers().members
	if l.node.snapshotIndex.Load() > replicaMatchIndex {
		if _, err := l.node.transport.InstallSnapshot(member, rafttypes.InstallSnapshotInput{}); err != nil {
			l.node.log.Error("install snapshot failed", zap.Error(err), zap.String("member", string(member)))
		}
		return nil
	}

	replicationTargetIndex := min(leadersNextIndex, replicaMatchIndex+inputEntriesCap)

	resp, err := l.appendLog(clusterMembers, replicationTargetIndex, leadersCommitedIndex, replicaMatchIndex, member)
	if err != nil && !errors.Is(err, ErrAppendEntryMisMatch) {
		l.node.log.Error("error occured while trying to append entry", zap.Error(err), zap.String("member", string(member)), zap.String("member_ip", clusterMembers[member].ip))
		return err
	}

	newMatchIndex := replicationTargetIndex - 1
	if resp != nil && errors.Is(err, ErrAppendEntryMisMatch) {
		newMatchIndex = resp.CommitIndex
		if replicaMatchIndex == resp.CommitIndex {
			newMatchIndex = 0
		}
	}

	mp.matchIndex.Store(newMatchIndex)
	select {
	case l.followerStateChange <- member:
	case <-l.ctx.Done():
	}
	return nil
}

func (l *leaderMode) stepDown(term int64) {
	l.node.mu.Lock()
	l.node.log.Info("stepping down as leader")
	defer l.node.mu.Unlock()
	if l.node.currentTerm.Load() >= term {
		return
	}
	if err := l.node.persist.SaveVoteState(term, ""); err != nil {
		l.node.log.Error("failed to save vote state", zap.Error(err))
		return
	}
	l.node.votedFor.Store("")
	l.node.currentTerm.Store(term)
	l.cancel()
	l.node.currentRole.Store(new(RoleFollower))
	l.node.log.Info("completed stepping down as leader")
}

func (l *leaderMode) appendLog(clusterMembers map[string]memberDetails, replicationTargetIndex int64, leadersCommitedIndex int64, startIndex int64, member string) (*rafttypes.AppendEntiresResponse, error) {
	appendEntries, err := l.getAppendEntries(startIndex, replicationTargetIndex, leadersCommitedIndex)
	if err != nil {
		return nil, err
	}
	resp, err := l.node.transport.AppendEntries(member, appendEntries)
	if err != nil {
		return nil, err
	}

	if !resp.Success {
		if resp.Term > l.leaderTerm {
			select {
			case l.higherTerm <- resp.Term:
			case <-l.ctx.Done():
			}
			l.node.log.Info("appending entry to follower failed, due to follower having greater term", zap.String("member", string(member)), zap.String("member_ip", clusterMembers[member].ip))
			return nil, ErrMembersCurrentTermHigher
		}

		l.node.log.Info("appending entry to follower failed", zap.String("member", string(member)), zap.String("member_ip", clusterMembers[member].ip))
		return &resp, ErrAppendEntryMisMatch
	}
	return nil, nil
}

func (l *leaderMode) getAppendEntries(followersMatchIndex int64, leadersNextIndex int64, leadersCommitedIndex int64) (rafttypes.AppendEntriesInput, error) {
	startIndex := followersMatchIndex
	endIndex := max(leadersNextIndex-1, 0)

	if endIndex == 0 {
		return rafttypes.AppendEntriesInput{
			Term:         l.leaderTerm,
			PrevLogIndex: 0,
			PrevLogTerm:  0,
			LeaderCommit: leadersCommitedIndex,
			LeaderName:   l.node.nodeName,
			Entry:        make([]*rafttypes.AppendLog, 0),
		}, nil
	}

	if startIndex == endIndex && endIndex != 0 {
		startIndex--
	}
	logs, err := l.node.persist.ReadLogs(startIndex, endIndex)
	if err != nil {
		return rafttypes.AppendEntriesInput{}, err
	}
	if len(logs) == 0 {
		return rafttypes.AppendEntriesInput{}, io.EOF
	}

	appendLogEntries := rafttypes.AppendEntriesInput{
		Term:         l.leaderTerm,
		PrevLogIndex: int64(logs[0].Index),
		PrevLogTerm:  int64(logs[0].Term),
		LeaderCommit: leadersCommitedIndex,
		LeaderName:   l.node.nodeName,
		Entry:        logs,
	}
	if startIndex == 0 {
		appendLogEntries.PrevLogIndex = 0
		appendLogEntries.PrevLogTerm = 0
	}
	if len(logs) >= 2 && startIndex != 0 {
		appendLogEntries.Entry = logs[1:]
	}

	return appendLogEntries, nil
}

func (l *leaderMode) run() {
	for {
		select {
		case p := <-l.node.proposalChan:
			if p.proposalType == rafttypes.LogTypeApplication {
				result, err := l.proposeLogEntry(p.data)
				p.rsp <- ProposalRsp{
					LeaderAddr: l.node.leaderAddr(),
					Err:        err,
					Promise:    result.promise,
				}
				continue
			}
			result, err := l.proposeClusterResize(p.data[0])
			p.rsp <- ProposalRsp{
				LeaderAddr: l.node.leaderAddr(),
				Err:        err,
				Promise:    result.promise,
			}
		case rpc := <-l.node.transport.Receiver():
			l.processRPC(rpc)
		case term := <-l.higherTerm:
			l.stepDown(term)
		case <-l.ctx.Done():
			for _, waiter := range l.waiters {
				waiter.Commit <- false
			}
			return
		case <-l.followerStateChange:
			l.matchIndex()

		}
	}
}

func newLeader(node *ClusterNode, leaderInitialData map[string]rafttypes.RequestVoteResponse) *leaderMode {
	ctx, cancel := context.WithCancel(node.ctx)
	totalFollowers := len(node.clusterManager.GetClusterMembers().members) - 1
	currentIndex := node.nextIndexs.Load()

	if _, err := node.persist.Append(&rafttypes.AppendLog{
		Index: currentIndex,
		Term:  node.currentTerm.Load(),
		Type:  rafttypes.LogTypeNewTermLeader,
		Data:  []byte("new term"),
	}); err != nil {
		node.log.Panic("failed to start leader", zap.Error(err))
		return nil
	}
	node.nextIndexs.Add(1)
	node.leaderName.Store(node.nodeName)

	leader := &leaderMode{
		ctx:                 ctx,
		cancel:              cancel,
		proposalTimeout:     node.writeTimeout,
		pulse:               node.heartBeat,
		waiters:             make([]Waiter, 0, 100),
		followerStateChange: make(chan string, totalFollowers),
		followerStateMap:    map[string]*followerState{},
		leaderTerm:          node.currentTerm.Load(),
		node:                node,
		higherTerm:          make(chan int64, 1),
		startIndex:          currentIndex,
	}

	leader.followerStateManager(func(name string, f *followerState) {
		if leaderInitialData[name].Voted {
			f.matchIndex.Store(leaderInitialData[name].CommitedIndex)
		}
	})

	return leader
}
