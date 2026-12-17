package io.github.origincoding.gossipglomers.challenges.gcounter

import io.github.origincoding.gossipglomers.clients.kv.KvClient
import io.github.origincoding.gossipglomers.clients.kv.compareAndSwapAs
import io.github.origincoding.gossipglomers.clients.kv.readAsOrDefault
import io.github.origincoding.gossipglomers.clients.kv.writeAs
import io.github.origincoding.gossipglomers.runtime.ErrorCode
import io.github.origincoding.gossipglomers.runtime.RpcException
import java.util.UUID

private const val COUNTER_KEY = "counter"
private const val READ_BARRIER_KEY = "read-barrier"

class GCounter(private val store: KvClient) {
    suspend fun read(): Long {
        // seq-kv 的读可以返回历史状态；先写一个不复用的值，把本节点的读写会话推到当前最新状态。
        store.writeAs(READ_BARRIER_KEY, UUID.randomUUID().toString())
        return readCounter()
    }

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
}
