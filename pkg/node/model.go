package node

type appendLogEntriesLeaderRsp struct {
	promise *Waiter
}

type proposalReq struct {
	proposalType string
	data         [][]byte
	rsp          chan ProposalRsp
}

type ProposalRsp struct {
	LeaderAddr string
	Err        error
	Promise    *Waiter
}
