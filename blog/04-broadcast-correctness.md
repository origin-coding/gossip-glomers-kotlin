# 广播返回成功时，消息可能还没出发

实验三是 Maelstrom 的 Broadcast。节点进程之间不直接连接，客户端把消息交给其中一个节点，过一会儿再从任意节点读。测试期间它反复做两件事：`broadcast` 一条新消息，`read` 一次当前集合。测试开始前，Maelstrom 还会给每个节点发一条 `topology` 消息，告诉它谁和谁相邻。命令还是 `./lab test broadcast ...`，三档只差节点数和分区开关：

| 阶段 | 跑法 | 多了什么 |
| --- | --- | --- |
| 3a | 1 节点 / 20 秒 / rate 10 | 本地集合 |
| 3b | 5 节点 / 20 秒 / rate 10 | topology、邻居、传播 |
| 3c | 3b + `--nemesis partition` | 重试、分区恢复 |

表里的节点数、时长、rate 分别对应 `--node-count`、`--time-limit`、`--rate`；3c 再加上 `--nemesis partition`。

3a 只有一个节点，消息收进本地集合就算完成；3b 加到 5 个节点，读可能落在任何一个节点上，消息得沿拓扑传过去；3c 在 3b 上打开网络分区，链路断了再恢复，消息不能丢。

落到代码上，你要实现三个 handler：`broadcast`、`read`、`topology`，再决定消息怎么沿邻居表传开。

这道题对“正确”的定义比直觉松。`read` 允许读到旧集合，只要这条消息最终会出现在每个节点上，并且任何 `read` 都不能返回一条从未被广播过的值。它要的是**最终一致**，不是线性一致。理解这一点，后面的代码才不显得奇怪：`broadcast_ok` 返回时，消息可能还躺在本地 outbox 里，一条网络包都没发。

节点先收下、先回包，再慢慢传。第 3 篇结尾留下的三个问题也在这里：handler 里怎么 fanout、传播完成怎么等、消息集合怎么在挂起点之间护住。下面按 3a → 3b → 3c 的顺序走。

## 一、三行代码，和一个反直觉的 ok

3a 是单节点广播。去掉错误处理和拓扑，核心就三个 handler：

```kotlin
node.on<BroadcastBody, EmptyBody>("broadcast") { request ->
    messages.add(request.body.message)
    EmptyBody
}
node.on<EmptyBody, ReadOkBody>("read") { ReadOkBody(messages.toList()) }
node.on<TopologyBody, EmptyBody>("topology") { EmptyBody }
```

三个 handler 对应题目的三个操作：`broadcast` 收一条消息，`read` 返回当前集合，`topology` 回一个 `topology_ok`。3a 只有单个节点，`topology` 没有邻居可算，这里直接返回 `EmptyBody`，运行时会把它补成 `topology_ok`。邻居计算要到 3b 才用得上。

`broadcast` 只做一次 `Set.add`，`read` 把整个集合返回。没有 RPC、没有邻居、没有重试。`broadcast_ok` 在 handler 返回后由运行时补头发出，此时消息只在本地内存里，还没有离开这个进程。

如果只跑 3a，你会觉得“广播”这个词名不副实。但前面说的 stale 读，在 3a 里就已经成立：`read` 可以暂时看不到某条已经 `broadcast` 的消息，只要它最终会出现在每个节点上，并且任何 `read` 都不能返回一条从未被广播过的值。

5 节点、20 秒、rate 10、带分区的 3c 运行把这层语义摊开了：203 次操作全部成功，96 次广播最终 stable，107 次读里有 73 次是 stale，lost 0、duplicated 0。`ok-fraction` 是 1.0，不是因为消息传得快，而是因为每个节点都先收下再慢慢传。

## 二、从集合到树：3b 多了什么

3b 把节点数加到 5，读可以落在任意节点上。每个节点需要两样东西：自己的集合，和一张“把消息发给谁”的邻居表。

邻居表由 `topology` 消息给出。Maelstrom 会把整张图的邻接表发给你，但你不一定要用：

```kotlin
sealed interface Topology {
    fun neighbors(nodeId: String, nodeIds: List<String>, supplied: Map<String, List<String>>): Set<String>
}
```

`Default` 用 Maelstrom 给的邻接表；`Star` 把所有叶子连到 `nodeIds.first()`；`Fanout(3)` 按 `node_ids` 顺序做一棵 3 叉树。`Topology` 是纯函数：只算邻居，不持有节点状态，也不发消息。它更像一个配置解析器，不是分布式算法。

`Star` 的中心取 `nodeIds.first()`。所有节点在 `init` 里拿到同一份 `node_ids`，所以各自算出的中心一致；如果节点对 `node_ids` 的顺序有分歧，星形就会裂成两个中心。Maelstrom 保证这份列表一致，代码才敢这么写。

`TopologyTest` 用 25 个节点钉了几件事：

```kotlin
graph.forEach { (node, neighbors) ->
    assertFalse(node in neighbors)
    neighbors.forEach { assertTrue(node in graph.getValue(it)) }
}
assertEquals(nodes.toSet(), visited)
assertEquals(2 * (nodes.size - 1), graph.values.sumOf { it.size })
```

无自环、边是双向的、图连通、度数之和是 `2(n-1)`。最后一条说明无向边数是 `n-1`：25 个节点，24 条边。每条广播最多走 24 条边，不是 25×24 条。

![两种拓扑：同样的 24 条边，不同的跳数](assets/04-broadcast-topologies.png)

星形和 3 叉树都是树，边数一样，区别在形状：星形最远 2 跳，中心一个人扛 24 条边；3 叉树每个节点最多 4 条边，但叶子到叶子最深 6 跳。这个区别在第 5 篇会变成 419ms 和 1143ms 的差距。这里先记住一件事：拓扑决定消息绕多远，不决定它该去哪。

## 三、广播里的三个决定

### 不在 handler 里 fanout

最直接的写法是在 `broadcast` handler 里遍历邻居，逐个 `rpc("gossip", ...)`。这会撞上第 3 篇的第一个决定：handler 能挂起，但挂起的是这一个 handler，不是整条事件循环；你等 N 个 RPC，客户端就要等 N 个 RTT（往返时间），分区时还要等每个 1 秒超时。25 节点时 N 是 24。把扇出移到后台，不是因为异步更高级，是因为同步版本在这道题里回不了包。

所以 `broadcast` 只做记账：

```kotlin
private fun accept(value: Long, source: String, outboxes: Map<String, Outbox>) {
    if (!messages.add(value)) return
    outboxes.forEach { (neighbor, outbox) ->
        if (neighbor != source) {
            outbox.messages.add(value)
            outbox.wakeups.trySend(Unit).getOrThrow()
        }
    }
}
```

`accept` 没有挂起点：`messages.add`、`outbox.messages.add`、`trySend` 都是同步调用。单线程保证了这段不会被打断，所以 `messages` 和每个 `Outbox` 都不需要锁。第 3 篇说“边界是挂起点”，这里就是最直接的例子：把扇出移出 handler，状态只剩下一段不可分割的记账。

假设 n1 收到一条 `broadcast 42`。`accept` 把 42 放进 `messages`，再放进 n1 到 n0 的 outbox，`broadcast` 就返回了。n1 上那条 `replicate` 协程在后台等 100ms，把 outbox 里的消息（可能已经不止 42）打包成一条 gossip 发给 n0。n0 收到后走同一个 `accept`，把 42 放进它到其他叶子的 outbox；其他叶子再各自收下。整条路径上，客户端只等了 n1 的本地 `add`。

唤醒信号用的是 `Channel.CONFLATED`。同一批消息里来 10 条，`trySend` 10 次也只留 1 个信号；`replicate` 醒来后看到的不是“10 个事件”，而是 outbox 里当前的 10 条消息。信号只是一个提醒，丢一个提醒没关系，outbox 里的消息还在。

`Outbox` 是 `topology` 第一次到达时创建的，每个邻居一个，之后不再变。`replicate` 的协程也是那时启动的，所以 outbox 的生命周期和节点的拓扑绑定：拓扑不换，协程不重启，积压也不会被清空。

### 等 topology 的 ready

`broadcast` 需要邻居表，但 topology 消息不一定先到。代码用一个 `CompletableDeferred` 等它：

```kotlin
node.on<TopologyBody, EmptyBody>("topology") { request ->
    val neighbors = topology.neighbors(node.id, node.nodeIds, request.body.topology)
    if (!ready.isCompleted) {
        val outboxes = neighbors.associateWith { Outbox() }
        ready.complete(outboxes)
        outboxes.forEach { (neighbor, outbox) ->
            node.background { replicate(neighbor, outbox) }
        }
    } else {
        require(ready.await().keys == neighbors) { "Changing broadcast topology is not supported" }
    }
    EmptyBody
}
```

`broadcast` 和 `gossip` 都先 `ready.await()`。如果 broadcast 比 topology 先到，handler 就挂起，等 topology 把它叫醒；不会崩，也不会拿着一张空邻居表把消息丢掉。

第二次 topology 只做 `require`，不重建 outbox。重建会把已经积压的消息清空。实验里 Maelstrom 只发一次 topology，所以这个限制踩不到；真要做动态拓扑，得先设计“旧 outbox 里的消息怎么迁移”，那不是几行代码能解决的。

### 重试只给幂等的消息

第 3 篇的第三个决定是“RPC 只试一次，超时是没收到确认，不等于没执行”。广播的 `gossip` 是这条规则最适合的例外：消息是一个集合，合并幂等，重发同一批不会多出一条。

`replicate` 的重试循环：

```kotlin
for (signal in outbox.wakeups) {
    delay(batchDelay)
    if (outbox.messages.isEmpty()) continue

    val batch = GossipBody(outbox.messages.toSet())
    outbox.messages.clear()
    var backoff = 250.milliseconds
    while (true) {
        try {
            node.rpc<GossipBody, EmptyBody>(neighbor, "gossip", batch)
            break
        } catch (_: RpcTimeoutException) {
            // 集合合并幂等，只有这里明确允许重发同一个批次。
        } catch (e: RpcException) {
            if (e.code != ErrorCode.TIMEOUT && e.code != ErrorCode.TEMPORARILY_UNAVAILABLE) throw e
        }
        delay(backoff)
        backoff = minOf(backoff * 2, 3.seconds)
    }
}
```

这里的 `batchDelay` 默认 100ms；第 5 篇会把它做成 `BROADCAST_BATCH_MS`，这篇先按 100ms 讲。

顺序是：先快照，再清空，再发。快照和清空之间没有挂起点，所以不会丢消息；发出去的是快照，等待 ACK 期间新到的消息进的是已经清空的 outbox，会触发下一次唤醒。如果反过来“发完再清”，新消息会被旧批次的 ACK 一起清掉；如果“不清”，每次重试都会把历史消息再发一遍。

`BroadcastNodeTest` 里有一条测试专门钉这个顺序：广播 1，拿到 `{1}`；广播 2，拿到 `{1}` 的重试（第一次 ACK 丢了）；把旧尝试的迟到响应喂回去，它不能确认新请求；再确认重试，才拿到 `{2}`；最后 `read` 是 `{1, 2}`。这条测试的名字叫 `lost ACK retries fixed batch and preserves messages received while waiting`。

这段重试只对 gossip 开放。运行时不做自动重试，因为它不知道业务是否幂等；广播知道，所以它在自己的后台任务里重试。换到 g-counter 的 `add`，同样的重试就会多加一次，那是[第 6 篇 GCounter](https://github.com/origin-coding/gossip-glomers-kotlin/blob/main/blog/06-gcounter.md)要处理的问题。

## 四、分区里的正确性

3c 在 5 个节点上打开 `--nemesis partition`。星形的中心被切掉时，叶子节点之间的 gossip 全部超时；outbox 里的消息不会消失，`replicate` 按 250ms → 3s 退避重试。读仍然返回本地集合，所以客户端看到的是一份旧集合。checker 允许这种读，因为它是 stale，不是 lost。

同一组参数（20 秒 / rate 10；3a 是 1 节点，3b/3c 是 5 节点）的三次运行：

| 运行 | 操作数 | 失败 | msgs/op | stable 广播 / stale 读 | stable 中位 | stable 最大 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3a（1 节点） | 196 | 0 | 2.02 | 107 / 0 | 0 | 0 |
| 3b（5 节点） | 206 | 0 | 5.53 | 113 / 47 | 0 | 201ms |
| 3c（5 节点 + 分区） | 203 | 0 | 4.47 | 96 / 73 | 2447ms | 11818ms |

3c 的中位 stable 是 2.4 秒，最大 11.8 秒。11.8 秒不是“消息永远到不了”，而是“这条消息在分区期间一直被扣在 outbox 里，链路恢复后才被重试发出去”。`lost-count 0`、`duplicated-count 0`、`ok-fraction 1.0`，正确性没有丢，丢的是时延。

73 次 stale 读不是 73 条消息丢了，而是 73 次 `read` 落在了“消息还在路上”的窗口里。96 次广播最终都 stable，lost 0，说明这 73 次读的旧集合后来都被补上了。`stable 最大 11818ms` 接近 20 秒测试时长的 60%，说明这条消息几乎等到了分区结束才传出去；如果分区再久一点，它还会等。

3c 能过而 3d 是另一道题，原因也在这里：3c 只问“最终到不到”，3d/3e 问“多快、多少条消息”。广播的“最终”可以很长，11.8 秒在 3c 里是合法答案。

## 五、这套代码承诺了什么

| 保证 | 靠什么 |
| --- | --- |
| 不丢 | 消息要么在本地集合，要么在某个 outbox；发送失败就重试到 ACK |
| 不重复可见 | 所有入口先过 `messages.add`，集合吃掉重复 |
| 最终到 | 拓扑连通，重试没有次数上限；链路恢复后继续发积压 |

这三条加起来是**最终一致**，不是线性一致，也不是读己之写。`read` 读本地集合，是题目允许的语义；如果要求“广播返回后任何节点立刻读到”，那就不是 3a–3c，而是另一道需要 quorum 或共识的题。

线性一致的广播需要每个 `read` 都看到所有已完成的 `broadcast`，那就得在读的时候问一圈、或者选一个 leader 排队；两种做法都要在分区时牺牲可用性。3a–3c 选的是反过来：读本地、先回包、用最终一致换可用性。两种做法服务的目标不同，没有谁更“高级”。

边界也要说清楚：拓扑是静态的，第二次 topology 直接失败；重试没有上限，死节点会让 outbox 一直涨；节点重启会丢掉内存里的集合。Maelstrom 的广播题不考这些，所以代码没有为它们付复杂度。

消息最终会到，这一点算是证明了。至于它到得多快、要花多少条消息，是[下一篇](https://github.com/origin-coding/gossip-glomers-kotlin/blob/main/blog/05-broadcast-performance.md)的事：25 个节点、4.6 条消息、419 毫秒。

---

**仓库**：[github.com/origin-coding/gossip-glomers-kotlin](https://github.com/origin-coding/gossip-glomers-kotlin)
**代码**：[BroadcastNode.kt](https://github.com/origin-coding/gossip-glomers-kotlin/blob/635a567/src/main/kotlin/io/github/origincoding/gossipglomers/challenges/broadcast/BroadcastNode.kt) · [Topology.kt](https://github.com/origin-coding/gossip-glomers-kotlin/blob/635a567/src/main/kotlin/io/github/origincoding/gossipglomers/challenges/broadcast/Topology.kt) · [BroadcastNodeTest.kt](https://github.com/origin-coding/gossip-glomers-kotlin/blob/635a567/src/test/kotlin/io/github/origincoding/gossipglomers/challenges/broadcast/BroadcastNodeTest.kt) · [TopologyTest.kt](https://github.com/origin-coding/gossip-glomers-kotlin/blob/635a567/src/test/kotlin/io/github/origincoding/gossipglomers/challenges/broadcast/TopologyTest.kt)
**本篇数据**（20 秒 / rate 10，提交 `635a567`）：
- `docs/runs/broadcast/20261128T221333-3a/`：1 节点，196 次操作，2.02 msgs/op
- `docs/runs/broadcast/20261128T221411-3b/`：5 节点，206 次操作，5.53 msgs/op，47 次 stale 读
- `docs/runs/broadcast/20261128T221449-3c-partition/`：5 节点 + 分区，203 次操作，0 失败，stable 中位 2447ms、最大 11818ms
