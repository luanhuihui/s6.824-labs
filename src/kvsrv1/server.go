/*
**

	lab2-step1:先完成可靠网络的并发通信
	server定义Map结构，不为客户端维护状态，高并发下扛不住
	保存的是key和value，内存消耗为O（key_num + value_num）

*
*/
package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/tester1"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type entry struct {
	value   string
	version rpc.Tversion
}

type KVServer struct {
	mu sync.Mutex

	// Your definitions here.
	kv map[string]entry
}

func MakeKVServer() *KVServer {
	kv := &KVServer{
		kv: make(map[string]entry),
	}
	// Your code here.
	return kv
}

// Get returns the value and version for args.Key, if args.Key
// exists. Otherwise, Get returns ErrNoKey.
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()

	e, ok := kv.kv[args.Key]
	if !ok {
		reply.Err = rpc.ErrNoKey
		return
	}

	reply.Value = e.value
	reply.Version = e.version
	reply.Err = rpc.OK
}

// Update the value for a key if args.Version matches the version of
// the key on the server. If versions don't match, return ErrVersion.
// If the key doesn't exist, Put installs the value if the
// args.Version is 0, and returns ErrNoKey otherwise.
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()

	e, exits := kv.kv[args.Key]
	if !exits {
		if args.Version != 0 {
			reply.Err = rpc.ErrNoKey
			return
		}
		kv.kv[args.Key] = entry{
			value:   args.Value,
			version: 1,
		}
		reply.Err = rpc.OK
		return
	}

	if e.version != args.Version {
		reply.Err = rpc.ErrVersion
		return
	}

	kv.kv[args.Key] = entry{
		value:   args.Value,
		version: e.version + 1,
	}
	reply.Err = rpc.OK
	return
}

// You can ignore all arguments; they are for replicated KVservers
func StartKVServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []any {
	kv := MakeKVServer()
	return []any{kv}
}
