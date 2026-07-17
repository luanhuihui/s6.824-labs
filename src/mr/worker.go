package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.
	for {
		args := AskTaskArgs{}
		reply := AskTaskReply{}

		ok := call("Coordinator.AskTask", &args, &reply)
		if !ok {
			time.Sleep(time.Second)
			continue
		}

		switch reply.Type {
		case MapTask:
			err := runMapTask(reply, mapf)
			if err != nil {
				log.Printf(
					"map task %d failed: %v",
					reply.TaskID,
					err,
				)
				time.Sleep(time.Second)
				continue
			}

			for !reportFinished(MapTask, reply.TaskID) {
				time.Sleep(time.Second)
			}

		case ReduceTask:
			err := runReduceTask(reply, reducef)
			if err != nil {
				log.Printf(
					"reduce task %d failed: %v",
					reply.TaskID,
					err,
				)
				time.Sleep(time.Second)
				continue
			}

			for !reportFinished(ReduceTask, reply.TaskID) {
				time.Sleep(time.Second)
			}

		case WaitTask:
			time.Sleep(time.Second)

		case ExitTask:
			return
		}
	}
	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

}

func runMapTask(
	task AskTaskReply,
	mapf func(string, string) []KeyValue,
) error {
	content, err := os.ReadFile(task.Filename)
	if err != nil {
		return fmt.Errorf("read %s: %w", task.Filename, err)
	}

	kva := mapf(task.Filename, string(content))

	buckets := make([][]KeyValue, task.NReduce)

	for _, kv := range kva {
		reduceID := ihash(kv.Key) % task.NReduce
		buckets[reduceID] = append(buckets[reduceID], kv)
	}

	for reduceID, bucket := range buckets {
		if err := writeIntermediate(
			task.TaskID,
			reduceID,
			bucket,
		); err != nil {
			return err
		}
	}

	return nil
}

func runReduceTask(
	task AskTaskReply,
	reducef func(string, []string) string,
) error {
	intermediate := make([]KeyValue, 0)

	for mapID := 0; mapID < task.NMap; mapID++ {
		filename := fmt.Sprintf(
			"mr-%d-%d",
			mapID,
			task.TaskID,
		)

		file, err := os.Open(filename)
		if err != nil {
			return fmt.Errorf("open %s : %w", filename, err)
		}

		decoder := json.NewDecoder(file)

		for {
			var kv KeyValue

			err := decoder.Decode(&kv)
			if err == io.EOF {
				break
			}
			if err != nil {
				file.Close()
				return fmt.Errorf("decode %s : %w", filename, err)
			}

			intermediate = append(intermediate, kv)
		}

		if err := file.Close(); err != nil {
			return err
		}
	}

	sort.Slice(intermediate, func(i, j int) bool {
		return intermediate[i].Key < intermediate[j].Key
	})

	return writeReduceOutput(task.TaskID, intermediate, reducef)
}

func reportFinished(taskType TaskType, taskID int) bool {
	args := FinishTaskArgs{
		Type:   taskType,
		TaskID: taskID,
	}

	reply := FinishTaskReply{}

	return call("Coordinator.FinishTask", &args, &reply)
}

func writeIntermediate(
	mapID int,
	reduceID int,
	kva []KeyValue,
) error {
	tmp, err := os.CreateTemp(".", "mr-tmp-*")
	if err != nil {
		return err
	}

	tempName := tmp.Name()
	success := false

	defer func() {
		tmp.Close()
		if !success {
			os.Remove(tempName)
		}
	}()

	encoder := json.NewEncoder(tmp)

	for _, kv := range kva {
		if err := encoder.Encode(&kv); err != nil {
			return err
		}
	}

	if err := tmp.Close(); err != nil {
		return err
	}

	finalName := fmt.Sprintf("mr-%d-%d", mapID, reduceID)

	if err := os.Rename(tempName, finalName); err != nil {
		return err
	}

	success = true
	return nil
}

func writeReduceOutput(
	reduceID int,
	intermediate []KeyValue,
	reducef func(string, []string) string,
) error {
	temp, err := os.CreateTemp(".", "mr-tmp-*")
	if err != nil {
		return err
	}

	tempName := temp.Name()
	success := false

	defer func() {
		temp.Close()
		if !success {
			os.Remove(tempName)
		}
	}()

	for i := 0; i < len(intermediate); {
		j := i + 1
		for j < len(intermediate) &&
			intermediate[j].Key == intermediate[i].Key {
			j++
		}

		values := make([]string, 0, j-i)
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}

		output := reducef(intermediate[i].Key, values)

		if _, err := fmt.Fprintf(
			temp,
			"%v %v\n",
			intermediate[i].Key,
			output,
		); err != nil {
			return err
		}

		i = j
	}

	if err := temp.Close(); err != nil {
		return err
	}

	finalName := fmt.Sprintf("mr-out-%d", reduceID)

	if err := os.Rename(tempName, finalName); err != nil {
		return err
	}

	success = true
	return nil
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
