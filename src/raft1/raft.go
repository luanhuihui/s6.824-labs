package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"

	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm int
	votedFor    int
	role        Role

	electionDeadline time.Time

	log         []logEntry
	commitIndex int
	lastApplied int

	//只在leader有意义
	nextIndex  []int
	matchIndex []int

	applyCh chan raftapi.ApplyMsg
}

type logEntry struct {
	Term    int
	Command interface{}
}

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

const (
	heartbeatInterval  = 100 * time.Millisecond
	minElectionTimeout = 400 * time.Millisecond
	electionJitter     = 300 * time.Millisecond
)

func (rf *Raft) resetElectionDeadlineLocked() {
	timeout := minElectionTimeout + time.Duration(rand.Int63n(int64(electionJitter)))
	rf.electionDeadline = time.Now().Add(timeout)
}

func (rf *Raft) becomeFollowerLocked(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
	}

	rf.role = Follower
	rf.resetElectionDeadlineLocked()
}

func (rf *Raft) becomeLeaderLocked() {
	rf.role = Leader

	lastIndex := len(rf.log) - 1

	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))

	for peer := range rf.peers {
		rf.nextIndex[peer] = lastIndex + 1
		rf.matchIndex[peer] = 0
	}

	rf.matchIndex[rf.me] = lastIndex
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	// var term int
	// var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogTerm  int
	LastLogIndex int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}

	myLastLogIndex := len(rf.log) - 1
	myLastLogTerm := rf.log[myLastLogIndex].Term

	upToDate := args.LastLogTerm > myLastLogTerm ||
		(args.LastLogTerm == myLastLogTerm && args.LastLogIndex >= myLastLogIndex)

	canVote := rf.votedFor == -1 || rf.votedFor == args.CandidateId

	if canVote && upToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.resetElectionDeadlineLocked()
	}

	reply.Term = rf.currentTerm
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []logEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(
	args *AppendEntriesArgs,
	reply *AppendEntriesReply,
) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false

	//1.拒绝任期过期的leader
	if args.Term < rf.currentTerm{
		return
	}

	//2.接收相同任期或者更高任期的leader
	rf.becomeFollowerLocked(args.Term)
	reply.Term = rf.currentTerm

	//3.判断leader的prevlogindex
	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(rf.log){
		return
	}

	//4.prevlog对齐但任期不一致
	if args.PrevLogTerm != rf.log[args.PrevLogIndex].Term{
		return
	}

	//5.找第一条冲突日志
	localIndex := args.PrevLogIndex + 1
	incomingIndex := 0

	for incomingIndex < len(args.Entries) && localIndex < len(rf.log){
		localEntry := rf.log[localIndex]
		incomingEntry := args.Entries[incomingIndex]

		if localEntry.Term != incomingEntry.Term{
			rf.log = rf.log[:localIndex]
			break
		}
		
		localIndex++
		incomingIndex++
	}

	//6.追加follower未拥有的日志
	if incomingIndex < len(args.Entries){
		rf.log = append(
			rf.log, 
			args.Entries[incomingIndex:]...)
	}

	//7.根据leader进度更新自己的commitIndex
	if args.LeaderCommit > rf.commitIndex{
		lastLogIndex := len(rf.log) - 1
		if args.LeaderCommit < lastLogIndex{
			rf.commitIndex = args.LeaderCommit
		}else{
			rf.commitIndex = lastLogIndex
		}
	}

	reply.Success = true
}

/*
*

	发送心跳需要拿到peer数组的内容，内部保存了对应rpc客户端连接，ip和tcp连接等等信息

*
*/
func (rf *Raft) sendAppendEntries(
	server int,
	args *AppendEntriesArgs,
	reply *AppendEntriesReply,
) bool {
	return rf.peers[server].Call(
		"Raft.AppendEntries",
		args,
		reply,
	)
}

// 发起选举
func (rf *Raft) startElection() {
	//存在竞争窗口，选举器校验资格通过后，可能会被并发修改角色或者选举ddl（判断shouldStart后执行选举前收到心跳）
	rf.mu.Lock()
	if rf.role == Leader || time.Now().Before(rf.electionDeadline) {
		rf.mu.Unlock()
		return
	}
	/***
		1.加锁
		2.切换身份为candidate，任期++
		3.投票给自己
		4.重置election ddl
		5.解锁
		6.广播RequestVote
	**/

	//不能在这里defer rf.mu.Unlock()，因为我们需要先解锁再广播，而非最后统一解锁
	rf.role = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionDeadlineLocked()

	electionTerm := rf.currentTerm
	votes := 1

	lastLogIndex := len(rf.log) - 1
	lastLogTerm := rf.log[lastLogIndex].Term

	rf.mu.Unlock()

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}

		go func(server int) {
			args := RequestVoteArgs{
				Term:         electionTerm,
				CandidateId:  rf.me,
				LastLogTerm:  lastLogTerm,
				LastLogIndex: lastLogIndex,
			}

			var reply RequestVoteReply

			if !rf.sendRequestVote(server, &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}

			if rf.role != Candidate || rf.currentTerm != electionTerm {
				return
			}

			if reply.VoteGranted {
				votes++

				if votes >= len(rf.peers)/2+1 {
					rf.becomeLeaderLocked()
					go rf.broadcastAppendEntries()
				}
			}

		}(peer)
	}
}

func (rf *Raft) broadcastAppendEntries() {
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}

		go rf.replicationToPeer(peer)
	}
}

func (rf *Raft) replicationToPeer(server int) {
	rf.mu.Lock()

	if rf.role != Leader {
		rf.mu.Unlock()
		return
	}

	requestTerm := rf.currentTerm
	nextIndex := rf.nextIndex[server]
	prevLogIndex := nextIndex - 1
	prevLogTerm := rf.log[prevLogIndex].Term

	entries := append(
		[]logEntry(nil),
		rf.log[nextIndex:]...,
	)

	args := AppendEntriesArgs{
		Term:         requestTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}

	rf.mu.Unlock()

	var reply AppendEntriesReply

	ok := rf.sendAppendEntries(server, &args, &reply)

	if !ok {
		return
	}

	retry := false

	rf.mu.Lock()

	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		rf.mu.Unlock()
		return
	}

	if rf.role != Leader || rf.currentTerm != requestTerm {
		rf.mu.Unlock()
		return
	}

	if reply.Success {
		matchedIndex := args.PrevLogIndex + len(args.Entries)

		if matchedIndex > rf.matchIndex[server] {
			rf.matchIndex[server] = matchedIndex
			rf.nextIndex[server] = matchedIndex + 1
		}
		
		rf.advanceCommitIndexLocked()
	} else {
		requestNextIndex := args.PrevLogIndex + 1
		if rf.nextIndex[server] == requestNextIndex && rf.nextIndex[server] > 1 {
			rf.nextIndex[server]--
			retry = true
		}
	}

	rf.mu.Unlock()

	if retry {
		go rf.replicationToPeer(server)
	}
}

func (rf *Raft) advanceCommitIndexLocked() bool{
	lastLogIndex := len(rf.log) - 1
	for index := lastLogIndex; index > rf.commitIndex; index--{
		if rf.currentTerm != rf.log[index].Term{
			continue
		}

		replicatedCount := 0

		for peer := range rf.peers{
			if rf.matchIndex[peer] >= index{
				replicatedCount++
			}
		}

		if replicatedCount >= len(rf.peers) / 2 + 1{
			rf.commitIndex = index
			return true
		}
	}
	return false

}

func (rf *Raft) applier(){
	for{
		rf.mu.Lock()

		if rf.lastApplied >= rf.commitIndex{
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		nextIndex := rf.lastApplied + 1

		msg := raftapi.ApplyMsg{
			CommandValid: true,
			Command: rf.log[nextIndex].Command,
			CommandIndex: nextIndex,
		}

		rf.lastApplied = nextIndex

		rf.mu.Unlock()

		rf.applyCh <- msg
	}
}

func (rf *Raft) heartbeatTicker() {
	for {
		time.Sleep(heartbeatInterval)

		rf.mu.Lock()
		isLeader := rf.role == Leader
		rf.mu.Unlock()

		//依旧存在竞争窗口，不过广播心跳的逻辑中本身就会先判断身份
		if isLeader {
			rf.broadcastAppendEntries()
		}
	}
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	// Your code here (3B).
	rf.mu.Lock()
	if rf.role != Leader {
		term := rf.currentTerm
		rf.mu.Unlock()
		return -1, term, false
	}

	term := rf.currentTerm

	rf.log = append(rf.log, logEntry{
		Term:    term,
		Command: command,
	})

	index := len(rf.log) - 1
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	rf.mu.Unlock()

	go rf.broadcastAppendEntries()

	return index, term, true
}

func (rf *Raft) ticker() {
	for true {
		// Your code here (3A)
		// Check if a leader election should be started.

		time.Sleep(10 * time.Millisecond)

		rf.mu.Lock()
		shouldStart := rf.role != Leader && time.Now().After(rf.electionDeadline)
		rf.mu.Unlock()

		//注意：此处存在竞争窗口
		if shouldStart {
			rf.startElection()
		}

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.applyCh = applyCh

	// Your initialization code here (3A, 3B, 3C).
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.role = Follower

	rf.log = []logEntry{
		{
			Term:    0,
			Command: nil,
		},
	}

	rf.commitIndex = 0
	rf.lastApplied = 0
	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
	// start ticker goroutine to start elections
	rf.mu.Lock()
	rf.resetElectionDeadlineLocked()
	rf.mu.Unlock()

	go rf.ticker()
	go rf.heartbeatTicker()
	go rf.applier()

	return rf
}
