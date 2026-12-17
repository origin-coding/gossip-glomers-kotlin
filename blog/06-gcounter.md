# 两个 add 都从 10 出发，为什么最后是 13？

广播那两篇里，集合合并是幂等的，所以重发一批 gossip 很便宜。计数器反过来：一次 `add` 如果被盲目重发，就会多加一次。实验四 GCounter 只有两个操作，正好逼你把这件事想清楚。

它还会暴露另一个容易漏掉的问题：**读也可能读到旧值，而且最终的读也只是普通 `read`**。这篇单独把 GCounter 讲完，顺手把后面两篇要反复用的四件工具摆出来：顺序一致性下读能有多旧、CAS 如何重试、超时为什么不能盲目重试、读屏障为什么能保证最终读准确。

## 一、两个操作，和一个反直觉的最终读

实验四是 Maelstrom 的 g-counter。节点不再互相 gossip；每个节点手里只有一个 `KvClient`，所有 `add` 和 `read` 都通过 Maelstrom 提供的 `seq-kv` 服务完成。官方验收命令是：

```sh
./lab test g-counter --rate 100 --time-limit 20 --nemesis partition
```

`lab` 默认给 g-counter 3 个节点，再追加 20 秒、每秒 100 次操作的操作压力和网络分区。

协议只有两个请求：

| 操作 | 请求 | 成功响应 |
| --- | --- | --- |
| `add` | `{"type":"add","delta":3}` | `add_ok` |
| `read` | `{"type":"read"}` | `read_ok`，带一个整数 `value` |

题目对正确性的要求比“每次读都返回最新值”松：

- 只增不减，`delta` 非负；
- 测试运行期间允许读到旧值；
- 停止写入后，每个节点的**最终读**必须落在一个可接受的计数范围内。

Maelstrom 的 g-counter 检查器算得很直白。它把成功（`ok`）的 add 的 delta 全部加起来，得到“确定发生”的下界；每个结果不确定（`info`）的 add，则既可以算发生，也可以算没发生，于是得到一段可接受区间。最后，它只检查带 `final?` 标记的那些 `read`。

这两点决定了实现的方向。第一，性能不是这道题的主要矛盾，**每个成功 add 都要在计数里恰好出现一次**。第二，最终读不是另一种 RPC：节点不知道哪一次会是最终读，所以每一次 `read` 都得具备“隔离结束后读到正确值”的能力。

## 二、先把旧实现跑一遍：1900 多次操作，卡在最后三行

实验四最初只有 21 行：

```kotlin
private const val COUNTER_KEY = "counter"

class GCounter(private val store: KvClient) {
    suspend fun read(): Long = store.readAsOrDefault(COUNTER_KEY, 0L)

    suspend fun add(delta: Long) {
        val current = read()
        store.compareAndSwapAs(
            key = COUNTER_KEY,
            from = current,
            to = current + delta,
            createIfNotExists = true,
        )
    }
}
```

它已经知道“先读、再 CAS”，但少了两个后续动作。用官方参数跑，结果是这样：

| 指标 | 数值 |
| --- | ---: |
| 操作总数 | 1983 |
| 成功 / 不确定 / 失败 | 1849 / 134 / 0 |
| add：成功 / 不确定 | 482 / 134 |
| read | 1367，全部成功 |
| `ok-fraction` | 0.9324 |
| 最终读（三个节点） | 907 / 907 / 910 |
| 可接受区间 | [910, 1241] |
| `:valid?` | **false** |

即使完全不看那 134 个不确定的 add，也已经能判定失败：**成功 add 的 delta 总和是 910，但两个节点最终只读到 907**。低于已确认增加量的读，不可能是“稍微旧一点”那么简单，它连已经确认的结果都漏了。

最后一行 `:valid? false` 来自 `:workload`：`907` 不在 `[910, 1241]` 内。这个区间之所以有一个 331 的上界差额，是因为检查器很保守：134 个 `info` add 都被当成“可能已经生效”，所以它允许最终值最多到 1241。实际上那些 add 收到的是明确的 CAS 冲突错误 22，并没有生效。

一次失败里其实叠着两个独立问题：

1. **CAS 冲突没有重试**，134 次 add 直接以错误结束，白白丢掉了可用性；
2. **`read` 直接读 `seq-kv`**，可能返回历史状态，连最终读也没有保证。

下面先解释为什么读会旧，再分别处理这两件事。

## 三、seq-kv 的“顺序一致”到底约束了谁

`seq-kv` 提供顺序一致（sequentially consistent）的键值存储。把它说得能指导写代码一点：

- 所有节点的操作可以排进同一个全序；
- 每个节点自己的操作，在这个全序里的先后顺序和程序顺序一致；
- 但一个节点的读，不保证看到“真实时间上最新”的写入。

也就是说，**同一节点不会倒退，跨节点却可能落后。** 节点 n0 已经写入了 10，n1 紧接着读，仍可能读到 9；但 n1 不会先读到 10，过一会儿又退回 9。

Maelstrom 0.2.4 里的 `seq-kv` 是这条语义的一个具体实现：它保留最近 32 个状态。写操作和**真正改变状态的 CAS** 都在最新状态上执行，执行后产生一个新状态；一个节点的读，则可以在“它上次到过的状态”到“当前最新状态”之间选一个返回。读完之后，这个节点到过的位置就推进到选中的那一格。

![seq-kv 的历史状态与读屏障](assets/06-gcounter-read-barrier.png)

这里有两条必须分开记的性质：

- **读可能旧**：读可以从候选范围里选任意一格，而不是只能选 head。
- **成功的写和 CAS 永远在 head 上执行**：CAS 的 `from` 是在和最新值比较，不是在和调用方手里的旧值比较。

第一条解释了为什么直接 `read` 会读到 907；第二条正是 CAS 能保护并发的根据。

### 顺便说清“GCounter”这个名字

分布式系统里的 G-Counter 通常指一种 CRDT：每个副本维护自己的那一格，合并时逐格取最大值，读的时候求和。Maelstrom 的 g-counter workload 只规定外部的只增行为，不要求内部必须是这种数据结构。这里按题目提示走的是另一条路：**共享 KV 上的单个计数器，加 CAS 重试和读屏障**。两者都能叫 grow-only counter，但实现取舍不同。本文后面提到 GCounter，指仓库里的这个类。

## 四、CAS：把“读—改—写”变成一个条件动作

CAS 的语义只有一句：如果 key 当前的值等于 `from`，就把它改成 `to`；否则拒绝。拒绝时抛 `RpcException`，错误码 22，状态不变。

两个节点都从 10 出发，各自要加 1 和加 2：

```text
n1: read -> 10
n2: read -> 10
n1: CAS(10 -> 11) 成功
n2: CAS(10 -> 12) 失败，error 22
```

如果没有 CAS，两边都写终值 11 或 12，就会覆盖掉对方。CAS 把第二次写入挡了下来，但旧实现只留下一个错误，没有继续走。补上重试后：

```kotlin
suspend fun add(delta: Long) {
    while (true) {
        val current = readCounter()
        try {
            store.compareAndSwapAs(
                key = COUNTER_KEY,
                from = current,
                to = current + delta,
                createIfNotExists = true,
            )
            return
        } catch (e: RpcException) {
            // 只有明确的条件失败才说明 CAS 没有生效，可以从新的值重试。
            // 超时不重试：第一次 CAS 可能已经成功，盲目重试会多加一次 delta。
            if (e.code != ErrorCode.PRECONDITION_FAILED) throw e
        }
    }
}

private suspend fun readCounter(): Long = store.readAsOrDefault(COUNTER_KEY, 0L)
```

![CAS 失败后重新读取再重试](assets/06-gcounter-cas-retry.png)

这段循环里有三个细节。

**一、失败是一次“没发生”，不是“结果未知”。** 错误码 22 明确表示条件不满足，`seq-kv` 没有修改值。因此重新读一次、用读到的值再做 CAS 是安全的。读到的值仍可能是旧的，那就再收到一次 22；这跟超时完全不同，下一节会专门讲。

**二、`createIfNotExists` 解决第一次创建。** 初始 key 不存在，`readCounter()` 得到 0。两个节点都拿着 `from = 0` 发起 CAS：第一个创建成功，第二个会收到 22，然后读到新值再重试。`readAsOrDefault` 只吞掉“key 不存在”（错误码 20）这一种情况，不会把超时或其他错误伪装成 0。

**三、本地锁不解决这个问题。** `Mutex` 或 `synchronized` 顶多保护同一个 JVM 里的协程或线程；三个节点是三个进程，各自锁住的只是自己。CAS 的特别之处在于，“比较”和“交换”是共享存储执行的一个原子动作，跨进程也成立。

还有一个容易漏的进度事实：**成功 add 的 delta 只在成功的 CAS 里加一次。** 从值 v 出发的一次失败 CAS 不改变状态；成功 CAS 把 v 变成 v + delta；之后的重试必须从新读到的值出发（若仍然读到旧值，会再得到一次 22）。于是所有成功 add 的更新串成一条链，不会出现两次成功的 CAS 都从同一个旧值出发。基线里 134 次冲突不是丢更新，而是被保护挡下的过期写入；问题只是旧代码没有继续走下一步。

## 五、超时不是冲突：一次不能重试的加法

上面循环只捕获 `RpcException`，而且只对错误码 22 继续。这是有意留的缺口。

`KvClient` 的 RPC 默认 1 秒超时。超时时 `Node.rpc` 抛的是 `RpcTimeoutException`，不是 `RpcException`。它在告诉调用方：“没有收到确认”；它**不告诉你**远端有没有执行。[第 3 篇](https://github.com/origin-coding/gossip-glomers-kotlin/blob/main/blog/03-runtime.md)把这件事叫“不确定”。如果这里也把它当成冲突，继续 `while (true)`：

```text
counter = 100，客户端 add(7)
发送 CAS(100 -> 107)，seq-kv 已经执行，但回包丢了 / 超时
如果重试：重新读到 107，再 CAS(107 -> 114)
最终变成 114：一次 add(7) 被算了两次
```

所以这段代码对超时的处理是让它向上抛。`Node` 会把它转成错误码 0 回给客户端；Maelstrom 检查器会把这次 add 记为 `info`，最终值可以包含这次 +7，也可以不包含，但不能把它当成两次。**宁可承认“不确定”，也不要悄悄多加一次。**

这也解释了为什么基线运行的可接受区间那么宽：`info` add 的 delta 总和是 134 个操作携带的全部增量，检查器用 `[确定和, 确定和 + 所有不确定增量]` 兜住可能的结果。安全性和可用性在这里做了明确的交换：CAS 冲突是确定失败，重试几乎必然能补上；超时则是结果未知，盲目重试会破坏计数器“每个成功增加恰好出现一次”的含义。

那能不能既重试又不多加？可以，但要额外的幂等信息：给每个 add 一个操作 ID，例如 `(nodeId, 本地递增序号)`，把“已应用过哪些 ID”也持久化进状态；重试同一个 ID 时先查是否做过，做过就直接回原来的结果。另一种办法是给计数器加版本号，让合并可以幂等。本文的 GCounter 没有加这份去重账本，因为题目允许最终一致性下把不确定的 add 算一次或零次，而加上去重表会把 21 行的小题扩成另一套协议。**后面的实验会补上这一步：Kafka 用所有者队列和 CAS 处理并发追加，事务用 `(counter, nodeId)` 版本号让重放同一批写入变成幂等的。**

这也对应仓库里的一条单元测试：`add does not retry when a CAS result is uncertain`。测试故意让 CAS 超时，然后断言后面没有第二条 RPC；另一条 `add retries a CAS conflict from a fresh read` 则从 key 不存在开始，依次喂入一次 22、新值 4 和第二次 CAS，验证它最终真的从 4 加到了 7。

## 六、最终读为什么还需要一个屏障

到这里，`add` 已经不会因为冲突丢更新了。可是 `read` 仍然是原来的：

```kotlin
suspend fun read(): Long = store.readAsOrDefault(COUNTER_KEY, 0L)
```

它直接向 `seq-kv` 要值，而 `seq-kv` 的读可能返回历史状态。即使所有 add 都成功、KV 里明明白白存着 1263，一个从没追到 head 的节点也可能在最终读里返回 1262。检查器只认最终读，还是会判失败。这就是第一个问题里那两次 907 的来源：不是 CAS 把值写丢了，而是读本身没有追到最新。

最后的实现只加了一行关键的写：

```kotlin
private const val COUNTER_KEY = "counter"
private const val READ_BARRIER_KEY = "read-barrier"

class GCounter(private val store: KvClient) {
    suspend fun read(): Long {
        // seq-kv 的读可以返回历史状态；先写一个不复用的值，把本节点的读写会话推到当前最新状态。
        store.writeAs(READ_BARRIER_KEY, UUID.randomUUID().toString())
        return readCounter()
    }

    private suspend fun readCounter(): Long = store.readAsOrDefault(COUNTER_KEY, 0L)
}
```

完整实现还在 `add` 里保留了上一节的冲突重试，整个文件一共 41 行。`read` 现在按顺序做两件事：

1. 往 `read-barrier` 这个和计数无关的 key 写一个**从未用过**的 UUID；
2. 再读 `counter`。

它为什么能保证最终读准确？因为顺序一致仍然保证同一个节点自己的操作先后有序。第 1 步的写改变了状态，按 `seq-kv` 的历史模型，它会在最新状态上执行，并把本节点的游标推到 head。随后第 2 步的读，只能从游标到 head 之间选状态；如果此时没有新的写入，候选范围只剩 head 这一格，读到的就是当前完整计数。如果两步之间有别的节点完成 add，这次读仍可能选到屏障时刻的旧状态——中间读允许这样——但**不会比屏障更旧**；下一次屏障会再把它推向前。写入停止后，最后一次屏障 + 读必落在最终状态。

UUID 不能换成固定值。`seq-kv` 对“新值和旧值相同”的写会视为状态没有变化，不会产生新的历史位置；写一个每次都不同的 token，才确保屏障真的把游标往前推。屏障也不改 `counter`，它只是这个节点在 `seq-kv` 里的“时间戳”。

还要注意一个实现分工：公开的 `read()` 才会写屏障；`add()` 循环里的 `readCounter()` 故意不写。CAS 冲突已经能处理 add 读到旧值的情况，给每次重试前都加一次屏障只是多花一条写；而对外可观察的最终读只有 `read()` 这一条路。

## 七、两轮实测：从 4.62 到 6.28 条消息

用官方参数（3 节点、20 秒、rate 100、`--nemesis partition`）在同一个 Docker 容器里重跑。修复前的提交是 `646cdac`，修复后的提交是 `2e22ce0`：

| 运行 | 操作数 | add：成功 / info | read | `ok-fraction` | 最终读 | 可接受区间 | 判定 |
| --- | ---: | ---: | ---: | ---: | --- | --- | --- |
| 修复前 `646cdac` | 1983 | 482 / 134 | 1367 | 0.9324 | 907 / 907 / 910 | [910, 1241] | false |
| 修复后第一轮 `2e22ce0` | 1940 | 644 / 0 | 1296 | 1.0 | 1263 / 1263 / 1263 | [1263, 1263] | **true** |
| 修复后第二轮 `2e22ce0` | 1929 | 653 / 0 | 1276 | 1.0 | 1226 / 1226 / 1226 | [1226, 1226] | **true** |

修复后两轮都是 0 失败、0 不确定；每个节点的最终读都精确等于已确认 add 的总和。两轮不是把同一组随机操作重放一遍，操作数和增量总和都在变，但判定一致。

代价也写在账上。三行总 `msgs-per-op` 分别是 4.624、6.275、6.283。把修复后第一轮的节点内部消息拆开看：

- `seq-kv` 服务端一共收发 8288 条消息，也就是 4144 次 RPC；
- 1296 次公开 `read` 各做一次屏障写加一次计数读，占 `1296 × 2 = 2592` 次 RPC；
- 剩下 `4144 - 2592 = 1552` 次 RPC 属于 `add`。每次尝试需要读一次、CAS 一次，所以一共 `1552 / 2 = 776` 次 CAS 尝试；
- 其中 644 次成功，`776 - 644 = 132` 次返回 22 后重试。第二轮同理：`8256 / 2 = 4128` 次 RPC，`4128 - 1276 × 2 = 1576`，`1576 / 2 = 788` 次尝试，`788 - 653 = 135` 次冲突重试。

也就是说，这次运行里约 17% 的 CAS 尝试撞上了竞争，每一次都安全地重试了。相比修复前，多出来的消息主要来自两处：每个 read 前的一条屏障写（每次 +2 条消息），以及 CAS 冲突后的“重读 + 再 CAS”（每次冲突 +4 条消息）。这 6.28 不是性能退步的结论，而是用消息换正确性：**冲突重试换来了不丢已确认的 add，屏障写换来了最终读的确定性。** 官方 g-counter 没有给消息数设预算，不能拿这里的 6.28 和广播的 4.6 直接比较快慢。

## 八、保证、边界，以及后面的两块地基

把现在的行为按场景列清楚：

| 场景 | 现在的行为 | 依据 |
| --- | --- | --- |
| CAS 返回 22 | 重新读，再用新 `from` 重试 | 明确未生效，可以安全重试 |
| CAS 超时 | 不自动重试，向客户端暴露不确定结果 | 可能已经生效，重试会多加一次 |
| `add_ok` | 成功修改已经由 `seq-kv` 接受，并且只计一次 | 成功的 CAS 操作最新 head，串成更新链 |
| 写入期间的普通 `read` | 可能读到旧值，但同一节点不会倒退 | 顺序一致，最终一致而非线性一致 |
| 写入停止后的最终 `read` | 返回当前完整计数 | 读前唯一 token 的屏障把游标推到 head |

边界同样要说清：

- **不是线性一致。** `add_ok` 返回后，另一个节点紧接着 `read` 仍可能看不到这次增加；题目允许旧读，只要求最终读正确。
- **不是绝对的高可用。** 只有 22 会重试；超时、临时不可用等错误会向上抛。这两轮官方运行没有出现这些错误，所以 `info` 为 0；出现时，这次 add 会表现为不确定，而不是假装成功。
- **一个热点 key 的 CAS 循环不无限扩展。** 100 次/秒、3 个节点下能全部收敛；规模再大，重试风暴和单一 key 竞争会成为瓶颈。分片或每个节点一格是后续的扩展方向，但那已经不是这道题的最小实现。
- **`seq-kv` 是实验服务。** 它只存在 Maelstrom 进程内，不是生产持久化存储；节点实现也没有本地计数状态，计数只活在共享 KV 里。

最后回到后面两篇。Kafka 会复用这里的 CAS 骨架：读日志尾、CAS 追加、只有 22 才重试；它把服务换成 `lin-kv`，并在默认的 batch/hash 路线里按 key 找 owner：hash 在本节点加锁，batch 把同一个 key 的追加放进队列，先串行化再 CAS，减少竞争。事务则会把本节故意没做的那部分补完：复制超时后重发同一个固定批次，靠每个事务唯一的 `(counter, nodeId)` 版本号去重，因此重试不会多算。**GCounter 这里留下的是一个原则和一个边界：确定失败可以重试，不确定的结果要么如实上报，要么先有幂等设计。**

下一篇：Kafka 风格的日志服务。

---

**仓库**：[github.com/origin-coding/gossip-glomers-kotlin](https://github.com/origin-coding/gossip-glomers-kotlin)
**代码**：[GCounter.kt](https://github.com/origin-coding/gossip-glomers-kotlin/blob/2e22ce0/src/main/kotlin/io/github/origincoding/gossipglomers/challenges/gcounter/GCounter.kt) · [GCounterTest.kt](https://github.com/origin-coding/gossip-glomers-kotlin/blob/2e22ce0/src/test/kotlin/io/github/origincoding/gossipglomers/challenges/gcounter/GCounterTest.kt)
**本篇数据**（3 节点 / 20 秒 / rate 100 / `--nemesis partition`，提交 `2e22ce0`）：
- `docs/runs/g-counter/20261217T214015-baseline/`：修复前（`646cdac`），1983 次操作，134 次 add 为 info，`ok-fraction` 0.9324，最终读 907/907/910，判定 false
- `docs/runs/g-counter/20261217T213858-fixed-1/`：修复后第一轮，1940 次操作，644 次 add 全部成功，最终读 1263/1263/1263，判定 true
- `docs/runs/g-counter/20261217T213936-fixed-2/`：修复后第二轮，1929 次操作，653 次 add 全部成功，最终读 1226/1226/1226，判定 true
