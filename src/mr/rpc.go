package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type TaskType int

const (
	MapTask TaskType = iota
	ReduceTask
	WaitTask
	ExitTask
)

type AskTaskArgs struct{}

type AskTaskReply struct {
	Type     TaskType
	TaskID   int
	Filename string
	NMap     int
	NReduce  int
}

type FinishTaskArgs struct {
	Type   TaskType
	TaskID int
}

type FinishTaskReply struct{}
