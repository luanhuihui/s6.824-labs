# Lab 3 Raft 3A/3B：选举、日志复制与提交

## 1. 实验定位

Lab 3 实现的是一个可以嵌入上层服务的 Raft 共识模块。多个 Raft 节点通过 RPC 维护同一条复制日志，并把已经安全提交的命令按照相同顺序交给各自的上层状态机。

Raft 本身不理解命令的业务含义。对它而言，KV Put、分布式锁操作或测试器传入的整数都只是一个不透明的 `Command`。Raft 负责的是：

- 选出唯一负责组织日志的 Leader；
- 接受上层提交的命令；
- 将命令复制到多数节点；
- 在安全条件满足后提交日志；
- 按日志顺序把命令交给上层状态机；
- Leader 故障或网络分区后重新选举；
- 新 Leader 修复不同节点之间不一致的日志后缀。

当前完成了两个阶段：

| 阶段 | 主要目标 |
|---|---|
| 3A | Leader 选举与空 AppendEntries 心跳 |
| 3B | 日志复制、冲突修复、提交与应用 |

3A 回答“现在由谁组织共识”，3B 回答“所有节点怎样对一系列命令达成一致”。

当前实现仍然只保存内存状态。节点崩溃重启后的恢复属于 3C，日志压缩和快照属于 3D。

## 2. 系统分层

系统可以分成三层：

| 层次 | 主要职责 |
|---|---|
| 客户端或测试器 | 寻找可用服务节点、提交请求、处理重试 |
| 上层服务 | 将业务请求转化为 Raft Command，等待命令真正应用 |
| Raft | 选举 Leader、复制日志、提交日志、输出 `ApplyMsg` |

在三节点系统中，每台机器都运行相同的上层服务，同时拥有一个本地 Raft 节点：

> Server 0 → Raft 0  
> Server 1 → Raft 1  
> Server 2 → Raft 2

客户端不负责把同一个请求同时发送给三个 Raft 节点。它通常先请求一台服务端：

1. 如果该服务端不是 Leader，本地 `Start()` 返回 `isLeader=false`；
2. 上层向客户端返回 WrongLeader 一类错误；
3. 客户端尝试下一台服务端；
4. 当前 Leader 接受命令后，由 Raft 内部通过 AppendEntries 复制给其他节点。

因此，客户端负责寻找 Leader，Raft Leader 负责副本复制。

## 3. Raft 状态模型

### 3.1 所有节点都维护的状态

| 字段 | 含义 |
|---|---|
| `currentTerm` | 当前节点已知的最高任期 |
| `votedFor` | 当前任期投票给了哪个候选人，未投票时为 -1 |
| `role` | Follower、Candidate 或 Leader |
| `electionDeadline` | 本地选举超时截止时间 |
| `log` | 当前节点保存的日志序列 |
| `commitIndex` | 已知已经安全提交的最高日志索引 |
| `lastApplied` | 已经交给上层状态机的最高日志索引 |
| `applyCh` | 向上层发送 `ApplyMsg` 的通道 |

### 3.2 只在 Leader 上有意义的状态

| 字段 | 含义 |
|---|---|
| `nextIndex[i]` | 下一次准备发送给节点 i 的日志索引 |
| `matchIndex[i]` | 已知节点 i 已复制的最高日志索引 |

`nextIndex` 用于寻找 Leader 与 Follower 的日志对齐点。

`matchIndex` 用于统计某条日志是否已经存在于多数节点，从而判断能否提交。

### 3.3 日志项

每条日志包含：

| 字段 | 含义 |
|---|---|
| `Term` | 创建该日志项时 Leader 的任期 |
| `Command` | 上层服务传入的实际命令 |

日志项的 term 不是该节点当前的 term，而是这条日志最初被 Leader 创建时的 term。即使日志后来被复制到更高任期，它的 term 也不会改变。

## 4. Term、角色与多数派

### 4.1 Term 是逻辑时代

Term 是单调增加的逻辑编号。每次候选人发起新选举时：

> currentTerm++

RPC 请求和回复都携带 term。任意节点发现更高 term 后，都必须更新 `currentTerm` 并退回 Follower。

旧 term 的节点可以继续认为自己是 Leader，但其他节点会拒绝它的 RPC。它无法获得多数派，因此不能提交新日志。

### 4.2 三种角色

| 角色 | 行为 |
|---|---|
| Follower | 接收 Leader RPC、响应投票、等待心跳 |
| Candidate | 发起选举、给自己投票、请求其他节点投票 |
| Leader | 接收上层命令、组织日志复制、推进提交 |

典型转换包括：

> Follower 超时 → Candidate  
> Candidate 获得多数票 → Leader  
> 任意角色发现更高 term → Follower  
> Candidate 收到同任期合法 AppendEntries → Follower

### 4.3 多数派的作用

N 个节点的多数派是：

> majority = N / 2 + 1

三节点需要两个，五节点需要三个。

多数派集合一定相交，这是 Raft 安全性的基础。任意两个多数派至少共享一个节点，因此已经被多数派确认的信息不可能完全绕过未来的多数派。

## 5. 3A：Leader 选举

### 5.1 随机选举超时

Follower 和 Candidate 都维护随机选举截止时间。长期没有收到合法 Leader 的 AppendEntries 时，节点发起新选举。

随机超时的作用是减少多个节点同时成为 Candidate 导致的平票。当前实现使用：

> election timeout = 400ms + [0, 300ms) 随机抖动

Leader 每 100ms 发送一轮 AppendEntries。正常情况下：

> heartbeat interval << election timeout

Follower 会在超时前不断重置 deadline，不会发起无意义的选举。

### 5.2 发起选举

节点选举超时后，在锁内执行：

1. 切换成 Candidate；
2. `currentTerm++`；
3. 投票给自己；
4. 重置选举 deadline；
5. 保存本轮选举的 term 和最后日志信息；
6. 解锁后并发发送 RequestVote。

不能在持有 `rf.mu` 时等待 RPC。网络可能延迟或丢包，如果持锁等待，会阻塞本地的 RequestVote、AppendEntries、`Start()` 和定时器逻辑。

### 5.3 RequestVote RPC

3B 完成后，请求参数不仅包含候选人身份，还包含日志新旧信息：

| 字段 | 含义 |
|---|---|
| `Term` | 候选人的任期 |
| `CandidateId` | 候选人编号 |
| `LastLogIndex` | 候选人最后日志索引 |
| `LastLogTerm` | 候选人最后日志任期 |

回复包含：

| 字段 | 含义 |
|---|---|
| `Term` | 接收方当前任期 |
| `VoteGranted` | 是否投票 |

一个节点在同一 term 最多投给一个候选人。重复收到同一候选人的请求时，可以再次回复已经授予的票，但不能把票改投给另一个候选人。

### 5.4 选举结果的并发检查

RequestVote RPC 返回时，发起者可能已经：

- 进入更高任期；
- 收到其他 Leader 的 AppendEntries；
- 不再是 Candidate；
- 已经赢得选举。

因此处理回复前必须确认：

> role 仍是 Candidate，并且 currentTerm 等于本轮 electionTerm

延迟到达的旧回复不能参与当前选举。

候选人获得多数票后切换为 Leader，并立即广播 AppendEntries，以尽快建立领导权并压制其他选举。

## 6. 3A 心跳与 AppendEntries

Raft 没有单独的 Heartbeat RPC。心跳是 `Entries` 为空的 AppendEntries。

3A 阶段 AppendEntries 只需要携带 Leader term 和身份。3B 将它扩展为完整日志复制 RPC，但心跳语义仍然保留。

Follower 收到 term 不小于自己的 AppendEntries 后：

- 承认发送方所在任期；
- 必要时切换为 Follower；
- 重置选举超时；
- 回复自己的当前 term。

心跳主要影响活性，不负责证明客户端命令已经完成。Leader 存活只代表系统当前有协调者，不代表某一条日志已经提交。

## 7. 3B：日志模型与索引

### 7.1 Dummy Entry

当前实现令 `log[0]` 是 term 为 0 的 dummy entry，第一条真实命令位于 index 1。

好处是：

- Raft 逻辑 index 与 Go slice 下标一致；
- 第一条 AppendEntries 可以合法使用 `PrevLogIndex=0`；
- 不需要为“日志前面没有任何项”增加大量分支。

当前 3B 中：

> lastLogIndex = len(log) - 1

3D 引入快照后，slice 下标和逻辑 index 会产生偏移，这个等式将不再成立。

### 7.2 Replicated、Committed 与 Applied

一条命令会经历三个不同阶段：

| 阶段 | 含义 |
|---|---|
| Replicated | 已写入一个或多个节点的 `log` |
| Committed | Raft 已确认该日志不会被未来 Leader 覆盖 |
| Applied | 已通过 `applyCh` 交给上层状态机 |

因此：

> 写入 Leader 本地日志 ≠ committed  
> 复制给某个 Follower ≠ committed  
> commitIndex 推进 ≠ 上层已经收到  
> ApplyMsg 发出才表示开始交给上层执行

区分这三个阶段，是理解 `Start()`、`matchIndex`、`commitIndex` 和 `lastApplied` 的关键。

## 8. Start 接口

上层通过：

> Start(command) → (index, term, isLeader)

尝试把命令加入 Raft 日志。

### 8.1 非 Leader

如果当前节点不是 Leader，`Start()` 立即返回 `isLeader=false`，不修改日志。

上层服务通常把这个结果转换成 WrongLeader，让客户端尝试其他服务器。

### 8.2 Leader

如果当前节点认为自己是 Leader：

1. 在锁内把 `(currentTerm, command)` 追加到本地日志；
2. 计算新日志的 index；
3. 更新 Leader 自己的 `matchIndex` 和 `nextIndex`；
4. 解锁；
5. 异步触发 AppendEntries 广播；
6. 立即返回 index、term 和 true。

`Start()` 不等待 RPC 发出，不等待 Follower 回复，也不等待多数节点复制成功。

因为广播通过 goroutine 触发，所以 `Start()` 返回时，RPC 甚至可能尚未真正开始。

### 8.3 返回 true 不等于操作成功

`isLeader=true` 只表示调用瞬间该节点认为自己是 Leader。网络分区中的旧 Leader 也可能暂时返回 true，并把命令加入自己的未提交日志。

上层服务不能仅凭 `Start()` 返回就向客户端报告最终成功。它必须等待对应日志通过 `applyCh` 被真正应用，或者在 term 变化、日志位置被其他命令占用、超时等情况下要求客户端重试。

## 9. 完整 AppendEntries 协议

### 9.1 请求参数

| 字段 | 含义 |
|---|---|
| `Term` | Leader 当前任期 |
| `LeaderId` | Leader 节点编号 |
| `PrevLogIndex` | 新 Entries 前一条日志的索引 |
| `PrevLogTerm` | `PrevLogIndex` 位置的任期 |
| `Entries` | 准备复制的日志，空数组表示没有新日志 |
| `LeaderCommit` | Leader 当前的提交位置 |

### 9.2 回复参数

| 字段 | 含义 |
|---|---|
| `Term` | Follower 当前任期 |
| `Success` | 日志一致性检查和追加是否成功 |

### 9.3 `sendAppendEntries` 与 `AppendEntries`

`sendAppendEntries` 是 RPC 调用端，负责通过 `labrpc.Call` 把请求发送到指定节点。

`AppendEntries` 是远端接收处理函数，负责检查 term、对齐日志、追加数据并填写 reply。

两者可以理解为：

> sendAppendEntries = RPC 客户端  
> AppendEntries = RPC 服务端

Handler 不通过 Go `return` 返回协议结果，而是修改 `reply` 指针。RPC 框架再把 reply 序列化并送回调用方。

### 9.4 两层 Success

发送方需要区分：

| 结果 | 含义 |
|---|---|
| `Call()` 返回 false | 没有成功获得 RPC 回复，reply 不可信 |
| `Call()` 返回 true、`reply.Success=false` | RPC 成功，但 Follower 拒绝日志 |
| `Call()` 返回 true、`reply.Success=true` | RPC 成功，Follower 接受日志 |

网络成功和 Raft 协议成功是两个不同层次。

## 10. Leader 发送日志

### 10.1 每个 Follower 的请求不同

Leader 根据 `nextIndex[i]` 为节点 i 构造：

> PrevLogIndex = nextIndex[i] - 1  
> PrevLogTerm = log[PrevLogIndex].Term  
> Entries = log[nextIndex[i]:]  
> LeaderCommit = commitIndex

Follower 的进度可能不同，因此不能像 3A 那样给所有节点复用完全相同的请求。

### 10.2 为什么复制 Entries

构造请求时，当前实现把待发送日志复制到独立 slice，然后释放锁并进行 RPC。

这样可以避免 RPC 使用 `rf.log` 的共享底层数组时，另一个 goroutine 通过 `Start()` 或 AppendEntries 修改日志。

### 10.3 RPC 返回后的状态验证

发送时会保存 `requestTerm`。RPC 返回后重新加锁，并检查：

- 回复 term 是否更高；
- 当前角色是否仍是 Leader；
- 当前 term 是否仍等于 requestTerm。

如果任何条件不满足，回复已经过期，不能再修改 `nextIndex`、`matchIndex` 或 `commitIndex`。

## 11. 空 Entries 如何自然成为心跳

Leader 不需要专门写“如果没有日志则发送心跳”的分支。

假设 Leader 最后日志 index 是 3：

> len(log) = 4

某个 Follower 已经匹配到 index 3 时：

> matchIndex[i] = 3  
> nextIndex[i] = 4

构造请求使用：

> Entries = log[4:]

得到的自然是空 slice。因此同一套复制函数自动表现为：

| 条件 | Entries | 行为 |
|---|---|---|
| `nextIndex[i] < len(log)` | 非空 | 复制缺失日志，同时续期 |
| `nextIndex[i] == len(log)` | 空 | 心跳和提交进度通知 |

Follower 处理空 Entries 时，日志比较和 append 循环自然跳过，但仍然会：

- 检查 term；
- 重置选举超时；
- 验证 `PrevLogIndex/PrevLogTerm`；
- 根据 `LeaderCommit` 推进提交位置。

因此心跳不是无意义的空包。

## 12. Follower 接收与对齐日志

### 12.1 处理顺序

Follower 的 AppendEntries handler 按以下顺序执行：

1. 初始化 `reply.Term` 和 `reply.Success=false`；
2. 拒绝小于 `currentTerm` 的旧 Leader；
3. 接受同任期或更高任期 Leader，并切换为 Follower；
4. 检查 `PrevLogIndex` 是否存在；
5. 检查该位置的 term 是否匹配；
6. 查找 Entries 中第一条冲突日志；
7. 删除冲突位置及其本地后缀；
8. 追加尚未拥有的 Entries；
9. 根据 `LeaderCommit` 推进 `commitIndex`；
10. 返回 `Success=true`。

### 12.2 PrevLogIndex 不存在

如果：

> PrevLogIndex >= len(Follower.log)

说明 Follower 的日志整体太短，无法证明双方在追加点之前一致。Follower 返回失败，Leader 回退该节点的 `nextIndex` 后重试。

这不是“日志中间出现空洞”。Raft 日志始终连续，只是 Follower 的尾部比 Leader 短。

### 12.3 PrevLogTerm 不一致

例如：

| index | 0 | 1 | 2 | 3 | 4 |
|---|---:|---:|---:|---:|---:|
| Leader term | 0 | 1 | 1 | 2 | 2 |
| Follower term | 0 | 1 | 1 | 3 | 3 |

Leader 使用：

> PrevLogIndex = 3  
> PrevLogTerm = 2

Follower 虽然存在 index 3，但本地 `log[3].Term=3`，因此拒绝。

Leader 继续回退，最终可能尝试：

> PrevLogIndex = 2  
> PrevLogTerm = 1

双方在 index 2 对齐后，Follower 才能接收后续日志。

### 12.4 查找第一条冲突

PrevLog 匹配后，从 `PrevLogIndex+1` 开始逐项比较本地日志和 Entries。

判断冲突只需要比较 term。Raft 的 Log Matching Property 保证：如果两个节点在同一 index 上具有相同 term，那么该位置以及之前的日志历史一致。

发现第一条 term 不同时：

> Follower.log = Follower.log[:conflictIndex]

然后追加 Leader 从该位置开始的剩余 Entries。

### 12.5 为什么不能无条件裁剪

不能每次都执行：

> log = log[:PrevLogIndex+1]

再追加 Entries。

因为空心跳也会进入 AppendEntries。无条件裁剪可能让心跳删除 Follower 已有的合法日志。

只有真正发现同一 index 的 term 冲突时，才删除该位置及其后缀。

## 13. nextIndex 与 matchIndex

### 13.1 Leader 初始化

节点成为 Leader 时，对所有 Follower 初始化：

> nextIndex[i] = Leader 最后日志索引 + 1  
> matchIndex[i] = 0

Leader 自己已经拥有全部本地日志：

> matchIndex[me] = Leader 最后日志索引

### 13.2 成功回复

AppendEntries 成功后：

> matchedIndex = PrevLogIndex + len(Entries)  
> matchIndex[i] = max(matchIndex[i], matchedIndex)  
> nextIndex[i] = matchIndex[i] + 1

使用单调增加更新，可以防止延迟到达的旧成功回复让复制进度倒退。

### 13.3 失败回复

当前 3B 实现采用简单回退：

> nextIndex[i]--

然后立即重试，直到找到双方最后一个匹配点。

多个复制 RPC 可能并发执行。处理失败回复时，需要确认 `nextIndex` 仍对应本次请求的起点，避免较旧的失败回复把已经成功推进的进度重新回退。

3C 的复杂测试通常需要冲突 term 快速跳转优化，而不是永远逐项回退。

## 14. 日志提交

### 14.1 Leader 统计多数复制

Leader 收到成功回复并更新 `matchIndex` 后，尝试推进 `commitIndex`。

对候选 index，统计：

> matchIndex[i] >= index 的节点数量

达到多数派后，该位置具备提交条件。

Leader 从最后日志向 `commitIndex+1` 逆序寻找。只要找到最大的可提交 index，它之前的日志也一起提交，不需要逐项设置。

### 14.2 只直接提交当前任期日志

Leader 还必须检查：

> log[index].Term == currentTerm

Leader 不能仅凭旧任期日志已经存在于多数节点，就直接宣布它提交。它需要先提交当前任期的一条日志；这条新日志提交后，其之前的旧任期日志被间接一起提交。

这是 Raft Figure 8 场景的关键安全规则。

### 14.3 Follower 更新提交位置

Leader 在后续 AppendEntries 中携带新的 `LeaderCommit`。

Follower 使用：

> commitIndex = min(LeaderCommit, Follower 最后日志索引)

Follower 不能把 `commitIndex` 推进到自己尚未拥有的位置。

周期性空心跳也会传播 `LeaderCommit`，所以即使没有新命令，Followers 最终仍能得知最新提交进度。

## 15. 日志应用

独立 applier goroutine 不断检查：

> lastApplied < commitIndex

存在已提交但未应用日志时，按顺序取：

> nextIndex = lastApplied + 1

构造：

> ApplyMsg{CommandValid, Command, CommandIndex}

并发送到 `applyCh`。

### 15.1 为什么依据 lastApplied

如果 `commitIndex=5`、`lastApplied=2`，待应用日志是：

> 3 → 4 → 5

下一条必须由 `lastApplied+1` 计算，不能使用 `commitIndex+1`。后者会得到 6，不仅跳过已经提交的日志，还可能直接数组越界。

### 15.2 为什么发送前释放锁

向 `applyCh` 发送可能阻塞。持锁发送会阻塞：

- RequestVote；
- AppendEntries；
- `Start()`；
- Leader 复制回复处理；
- 选举定时器。

因此先在锁内读取日志并更新必要状态，再解锁发送。

当前实现使用短暂 sleep 轮询提交进度。后续可以使用 `sync.Cond`，在 `commitIndex` 推进时立即唤醒 applier。

## 16. 选举限制与 Leader 完整性

3A 只按 term 和 `votedFor` 决定是否投票还不够。日志落后的节点可能在部分节点断线时获得多数票，然后覆盖已经提交的日志。

3B 为 RequestVote 加入日志新旧判断：

1. 候选人的 `LastLogTerm` 更大，则候选人更新；
2. 最后 term 相同，`LastLogIndex` 更大或相等，则候选人至少一样新；
3. 其他情况拒绝投票。

判断顺序必须先 term 后 index。更长但最后 term 更旧的日志，不比更短但最后 term 更新的日志新。

这一限制使未来 Leader 必须包含已经提交的日志，是 Leader Completeness 的关键组成部分。

## 17. 并发控制

Raft 的难点不只是论文规则，还包括同一节点内部的并发交错。

一把 `rf.mu` 保护：

- term、vote 和 role；
- election deadline；
- log；
- commitIndex 和 lastApplied；
- nextIndex 和 matchIndex。

### 17.1 锁内做什么

适合在锁内完成：

- 检查和修改共享状态；
- 构造某次 RPC 使用的状态快照；
- 更新角色和 term；
- 追加或裁剪日志；
- 根据 matchIndex 推进提交位置。

### 17.2 锁外做什么

必须或适合在锁外完成：

- 等待 RPC；
- 向可能阻塞的 `applyCh` 发送；
- sleep；
- 启动广播 goroutine。

### 17.3 RPC 回复为什么必须再次验证

RPC 发出和返回之间可能发生：

> Leader 发出请求  
> 收到更高 term，退回 Follower  
> 旧 RPC 回复到达

如果不检查 requestTerm 和当前角色，旧回复可能错误修改新任期状态。

并发程序不能假设“发请求时成立的条件，收到回复时仍然成立”。

## 18. 客户端、服务端与 Leader

所有机器都运行上层服务，但一次客户端请求不需要同时命中所有服务器。

典型过程是：

1. 客户端优先请求上次成功的服务器；
2. Follower 调用本地 `Start()` 后发现自己不是 Leader；
3. 客户端收到 WrongLeader，尝试下一台；
4. Leader 接受命令并通过内部 Raft RPC 复制；
5. 上层等待 ApplyMsg 后再确认请求成功。

网络分区期间可能同时存在一个真正拥有多数派的新 Leader，以及一个仍自认为是 Leader 的旧节点。旧节点可以把命令写入本地日志，但无法获得多数复制，因此不能产生最终成功结果。

客户端超时重试可能让同一个业务请求再次进入 Raft。后续 KV Raft 需要使用 ClientID 和 RequestID 去重，避免同一个非幂等命令执行多次。

## 19. 正确性目标与不变量

### 19.1 Election Safety

同一个 term 最多产生一个获得多数票的 Leader。

### 19.2 Leader Append-Only

Leader只向自己的日志尾部追加，不覆盖或删除自己的日志。Follower 的冲突后缀由当前 Leader 通过 AppendEntries 修复。

### 19.3 Log Matching

如果两个日志在同一 index 上具有相同 term，那么它们在该 index 及之前的日志相同。

`PrevLogIndex/PrevLogTerm` 检查和冲突后缀删除共同维护这个性质。

### 19.4 Leader Completeness

一条日志在某 term 提交后，更高 term 的所有 Leader 都包含该日志。

投票时的日志新旧限制保护这一性质。

### 19.5 State Machine Safety

如果某个状态机已经在 index i 应用了一条命令，其他节点不能在相同 index 应用不同命令。

提交规则、Leader 完整性和按 index 顺序 Apply 共同保证这一目标。

### 19.6 活性边界

只要多数节点存活、能够互相通信，并且网络最终能及时传递消息，系统就能选出 Leader 并继续提交日志。

没有多数派时，Raft 停止推进，但不能为了可用性错误提交少数派日志。

## 20. 测试与调试

### 20.1 3A 测试覆盖

3A 主要验证：

- 初始 Leader 选举；
- Leader 网络故障后的重新选举；
- 多轮网络变化下不会在同一 term 产生多个 Leader。

### 20.2 3B 测试覆盖

3B 主要验证：

- 基本日志一致；
- RPC 字节数不过高；
- Follower 故障时多数派继续工作；
- Leader 故障后新 Leader 继续提交；
- 没有多数派时不能提交；
- Follower 重连后追赶日志；
- 并发 `Start()` 具有连续且唯一的 index；
- 分区旧 Leader 重新加入后修复冲突日志；
- 大段错误日志可以在规定时间内回退；
- 正常运行时 RPC 数量合理。

### 20.3 正确测试命令

这个仓库的测试器会启动独立的 `src/main/raft1d` 进程。只在 `src/raft1` 中运行 `go test`，可能继续使用以前编译的旧 daemon。

应该在 `src` 目录通过 Makefile 测试：

> make RUN='-run 3A -count=1' raft1  
> make RUN='-run 3B -count=1' raft1

Makefile 会先重新构建：

> go build -race -o main/raft1d main/raft1d.go

再运行测试。

这次调试中曾出现：源码已经更新，但 `main/raft1d` 的时间戳仍是旧版本。直接 `go test` 一直在测试旧实现，表现为修复后仍然无法 agreement。比较源码与 daemon 时间戳、检查测试器的进程启动方式，最终定位到了构建链路问题。

### 20.4 一条命令的调试链路

遇到 `failed to reach agreement` 时，不应只盯着最终报错。可以沿着命令生命周期逐层定位：

1. `Start()` 是否被 Leader 调用；
2. Leader 本地 log 是否追加；
3. AppendEntries 是否带上正确 PrevLog 和 Entries；
4. Follower 是否返回 Success；
5. Leader 的 matchIndex 是否推进；
6. commitIndex 是否达到目标 index；
7. Follower 是否通过 LeaderCommit 推进；
8. lastApplied 是否连续增长；
9. applyCh 是否收到正确 ApplyMsg。

第一次状态停止推进的位置，通常就是故障所在层。

### 20.5 Race Detector 与时间线

`-race` 检查同一进程中的内存数据竞争，但不能证明 Raft 协议正确。

测试失败时生成的 Porcupine HTML 时间线可以查看：

- 网络连接变化；
- 节点关闭和重启；
- 测试器在什么时刻检查 Leader 或 agreement；
- 故障出现在哪个阶段。

调试日志最好包含：

> server、term、role、RPC 类型、PrevLogIndex、Entries 范围、commitIndex

只打印“成功/失败”通常不足以重建并发事件顺序。

## 21. 常见问题与易错点

### 21.1 AppendEntries 为什么没有 Go 返回值

RPC Handler 通过 `reply` 指针返回协议结果。`labrpc.Call()` 的 bool 表示是否成功收到回复，`reply.Success` 表示 Follower 是否接受日志。

### 21.2 心跳在哪里被特殊处理

没有专门分支。Follower追上后 `nextIndex=len(log)`，切片 `log[nextIndex:]` 自然为空，周期性 AppendEntries 自动成为心跳。

### 21.3 Start 是发送后返回还是提交后返回

都不是严格意义上的“发送后”。它在本地追加并启动异步广播后立即返回，不等待 RPC 真正开始，更不等待多数 Success。

### 21.4 PrevLogIndex 太大代表什么

代表 Follower 日志尾部太短，缺少该位置；不代表日志中间存在空洞。

### 21.5 PrevLogIndex 存在为什么还要比较 term

相同 index 可能来自不同 Leader 和不同历史。只有 index 与 term 同时匹配，才能证明双方在该位置之前拥有共同前缀。

### 21.6 为什么不比较 Command

同 index、同 term 的日志根据 Raft Log Matching Property 必须相同。term 足以作为一致性检查依据。

### 21.7 为什么 `advanceCommitIndexLocked` 只检查当前 term

这是为了避免旧任期日志在特殊 Leader 更换场景中被错误直接提交。当前任期日志提交后，旧日志会被间接提交。

### 21.8 为什么函数返回 bool 可以不接

Go 允许丢弃普通函数调用的返回值。如果 bool 只是表示 `commitIndex` 是否推进，而当前实现依靠周期心跳和轮询 applier，则可以忽略；更清晰的设计是用它立即广播 LeaderCommit 或唤醒条件变量。

### 21.9 为什么 `lastApplied+1`，不能 `commitIndex+1`

`commitIndex` 是已提交上界，`lastApplied` 是已经处理到的位置。待应用区间是 `(lastApplied, commitIndex]`，下一条只能是 `lastApplied+1`。

### 21.10 为什么不能持锁发送 RPC 或 ApplyMsg

二者都可能阻塞。持锁等待外部组件会让整个 Raft 节点无法处理其他状态转移，并可能形成死锁或长时间停顿。

## 22. 关键设计取舍

| 设计选择 | 获得的好处 | 付出的代价 |
|---|---|---|
| Dummy entry | 3B 索引简单 | 3D 仍需重新抽象快照偏移 |
| 一把 Raft mutex | 状态转移容易推理 | 锁粒度较粗 |
| RPC 前复制 Entries | 避免共享 slice 并发问题 | 每次发送存在复制成本 |
| 每次 Start 立即广播 | 提交延迟低 | 并发 Start 较多时 RPC goroutine 增加 |
| 周期性 AppendEntries | 心跳、追赶、提交通知统一 | 空 RPC 带来固定开销 |
| nextIndex 逐项回退 | 实现简单 | 大段冲突日志时 RPC 较多 |
| applier 轮询 | 实现简单，不需额外同步结构 | 最多增加一个轮询周期延迟 |
| Start 异步返回 | Raft 接口响应快 | 上层必须另外等待应用结果 |
| 只提交当前 term 日志 | 保证 Figure 8 安全性 | 旧日志可能要等待新任期日志间接提交 |

## 23. 当前方案的边界

当前 3A/3B 实现已经通过对应测试，但仍不具备：

- 节点崩溃后的 term、vote 和日志恢复；
- 持久化状态与回复之间的顺序保证；
- 日志压缩和快照；
- 为严重日志冲突设计的 term 级快速回退；
- 上层客户端请求去重；
- Leader 只读请求的线性一致性协议；
- 成员变更；
- goroutine 生命周期和显式 Kill 控制；
- 生产级批处理、流水线、限流和可观测性。

当前提交推进主要由 Follower 成功回复触发。若要完整支持单节点集群，`Start()` 在更新 Leader 自己的 `matchIndex` 后也应主动执行一次提交判断，因为单节点不会收到任何 Follower 回复。

## 24. 后续演进

### 24.1 3C：持久化

3C 需要持久化：

- `currentTerm`；
- `votedFor`；
- `log`。

每次这些字段变化时，都要在对外回复依赖该状态的结果之前保存。节点启动时通过 `readPersist` 恢复。

3C 还会加强：

- crash/restart；
- 不可靠网络；
- 持续 churn；
- Figure 8；
- 冲突 term 快速回退。

### 24.2 冲突快速回退

Follower 拒绝 AppendEntries 时，可以额外返回：

| 字段 | 含义 |
|---|---|
| `XTerm` | 冲突位置的 term |
| `XIndex` | 该冲突 term 第一次出现的位置 |
| `XLen` | Follower 当前日志长度 |

Leader 利用这些信息一次跳过整个冲突 term，而不是每次只执行 `nextIndex--`。

### 24.3 3D：Snapshot

日志不能无限增长。上层状态机将已应用状态编码成 snapshot 后调用 Raft，Raft可以裁剪被快照覆盖的日志前缀。

3D 需要引入：

- `lastIncludedIndex`；
- `lastIncludedTerm`；
- 逻辑 index 与 slice 下标映射；
- snapshot 与 Raft 状态原子保存；
- InstallSnapshot RPC；
- 落后过多的 Follower 通过 snapshot 追赶。

### 24.4 KV Raft

后续上层 KV 服务需要解决：

- 客户端寻找 Leader；
- Start 返回后等待对应 ApplyMsg；
- index 被其他命令占据；
- term 变化和超时；
- ClientID/RequestID 去重；
- KV 状态和去重状态进入 snapshot；
- 读操作的线性一致性。

## 25. 可以继续思考的问题

1. 为什么单纯“日志存在于多数节点”仍不足以直接提交任意旧任期日志？
2. 如果投票时不检查 LastLogTerm/LastLogIndex，会出现怎样的已提交日志覆盖？
3. 为什么 AppendEntries 必须同时携带 PrevLogIndex 和 PrevLogTerm？
4. 如果空心跳无条件裁剪 Follower 后缀，会破坏什么性质？
5. RPC 发出后角色发生变化，为什么旧回复不能再更新 nextIndex？
6. 多个并发复制 RPC 的失败回复怎样使 nextIndex 错误倒退？
7. 为什么 LeaderCommit 必须与 Follower 本地最后索引取最小值？
8. Start 返回 true 后，旧 Leader 为什么仍可能无法完成请求？
9. 上层怎样确认 ApplyMsg 对应自己最初提交的那条 Command？
10. 如何使用 sync.Cond 替换 applier 的轮询，并避免丢失唤醒？
11. 节点回复投票或 AppendEntries 之前，哪些状态必须先持久化？
12. Snapshot 后如何继续执行 PrevLogIndex/PrevLogTerm 检查？

## 26. 总结

Lab 3A/3B 建立了一条完整的复制状态机命令路径：

- 随机选举超时减少平票；
- term 和多数投票选出 Leader；
- 心跳使用空 AppendEntries，而不是独立协议；
- `Start()` 只负责接受并异步启动命令复制；
- `PrevLogIndex/PrevLogTerm` 找到日志共同前缀；
- Follower 删除冲突后缀并接受 Leader 日志；
- `nextIndex` 驱动追赶，`matchIndex` 提供多数复制证据；
- 当前任期提交限制保护跨任期安全性；
- `commitIndex` 与 `lastApplied` 区分协议提交和状态机执行；
- `applyCh` 把通用 Raft 与具体上层服务解耦；
- term、role 和 requestTerm 检查抵御并发旧 RPC 回复；
- 正确构建独立 raft1d 是新版测试流程的一部分。

3A 的重点是身份和任期，3B 的重点是历史和顺序。完成 3B 后，Raft 已经能在节点掉线、Leader 更换和网络分区下维护内存日志一致性。3C 和 3D 将继续解决时间和空间上的两个问题：重启后不能失忆，长期运行时日志不能无限增长。
