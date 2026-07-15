package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "time"
import "sync"

type Coordinator struct {
	// Your definitions here.
	mu sync.Mutex

	mapTasks    []Task
	reduceTasks []Task
	nMap        int
	nReduce     int
	phase       Phase
}

type TaskState int

const (
	TaskIdle TaskState = iota
	TaskRunning
	TaskFinished
)

type Phase int

const (
	MapPhase Phase = iota
	ReducePhase
	DonePhase
)

type Task struct {
	ID        int
	Filename  string
	State     TaskState
	StartTime time.Time
}

// Your code here -- RPC handlers for the worker to call.
/***
	请求任务：判断阶段并分发任务
**/
func (c *Coordinator) AskTask(
	args *AskTaskArgs,
	reply *AskTaskReply,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.recycleTimeOutTask()

	c.advanceTask()

	switch c.phase {
	case MapPhase:
		if c.assignTask(c.mapTasks, MapTask, reply) {
			return nil
		}

		reply.Type = WaitTask
		return nil

	case ReducePhase:
		if c.assignTask(c.reduceTasks, ReduceTask, reply) {
			return nil
		}

		reply.Type = WaitTask
		return nil

	case DonePhase:
		reply.Type = ExitTask
		return nil
	}

	return nil

}

/*
**

	分配任务，需要区分任务状态与类型

*
*/
func (c *Coordinator) assignTask(
	tasks []Task,
	taskType TaskType,
	reply *AskTaskReply,
) bool {
	for i := range tasks {
		if tasks[i].State != TaskIdle {
			continue
		}

		tasks[i].State = TaskRunning
		tasks[i].StartTime = time.Now()

		reply.Type = taskType
		reply.TaskID = tasks[i].ID
		reply.Filename = tasks[i].Filename
		reply.NMap = c.nMap
		reply.NReduce = c.nReduce

		return true
	}
	return false
}

/***
	上报任务完成：修改对应状态
**/

func (c *Coordinator) FinishTask(
	args *FinishTaskArgs,
	reply *FinishTaskReply,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case MapTask:
		if args.TaskID >= 0 && args.TaskID < len(c.mapTasks) {
			c.mapTasks[args.TaskID].State = TaskFinished
		}
	case ReduceTask:
		if args.TaskID >= 0 && args.TaskID < len(c.reduceTasks) {
			c.reduceTasks[args.TaskID].State = TaskFinished
		}
	}

	c.advanceTask()

	return nil
}

/*
**

	切换阶段：先判断是否所有的对应任务已经完成，完成则进入下一阶段

**
*/
func (c *Coordinator) allFinished(tasks []Task) bool {
	for _, task := range tasks {
		if task.State != TaskFinished {
			return false
		}
	}
	return true
}

func (c *Coordinator) advanceTask() {
	for {
		switch c.phase {
		case MapPhase:
			if !c.allFinished(c.mapTasks) {
				return
			}
			c.phase = ReducePhase

		case ReducePhase:
			if !c.allFinished(c.reduceTasks) {
				return
			}
			c.phase = DonePhase

		case DonePhase:
			return
		}
	}
}

/*
**

	超时判断与恢复

*
*/
const taskTimeOut = 10 * time.Second

func recycleTask(tasks []Task) {
	now := time.Now()

	for i := range tasks {
		if tasks[i].State != TaskRunning {
			continue
		}

		if now.Sub(tasks[i].StartTime) > taskTimeOut {
			tasks[i].State = TaskIdle
		}
	}
}

func (c *Coordinator) recycleTimeOutTask() {
	switch c.phase {
	case MapPhase:
		recycleTask(c.mapTasks)

	case ReducePhase:
		recycleTask(c.reduceTasks)
	}
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Your code here.
	c.advanceTask()
	return c.phase == DonePhase
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{
		nMap:        len(files),
		nReduce:     nReduce,
		phase:       MapPhase,
		mapTasks:    make([]Task, len(files)),
		reduceTasks: make([]Task, nReduce),
	}

	// Your code here.
	for id, filename := range files {
		c.mapTasks[id] = Task{
			ID:       id,
			Filename: filename,
			State:    TaskIdle,
		}
	}

	for id := 0; id < nReduce; id++ {
		c.reduceTasks[id] = Task{
			ID:    id,
			State: TaskIdle,
		}
	}

	c.server(sockname)
	return &c
}
