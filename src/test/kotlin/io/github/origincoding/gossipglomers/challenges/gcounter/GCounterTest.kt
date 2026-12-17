package io.github.origincoding.gossipglomers.challenges.gcounter

import io.github.origincoding.gossipglomers.clients.kv.kv
import io.github.origincoding.gossipglomers.runtime.Envelope
import io.github.origincoding.gossipglomers.runtime.type
import io.github.origincoding.gossipglomers.runtime.ErrorCode
import io.github.origincoding.gossipglomers.runtime.NodeHarness
import io.github.origincoding.gossipglomers.runtime.RpcException
import io.github.origincoding.gossipglomers.runtime.RpcTimeoutException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put

class GCounterTest {
    @Test
    fun `add retries a CAS conflict from a fresh read`() = runBlocking {
        withTimeout(5000) {
            val h = NodeHarness(this)
            val counter = GCounter(h.node.kv())
            val add = async { counter.add(3) }

            val firstRead = h.next()
            assertEquals("read", firstRead.type)
            assertEquals("counter", firstRead.body.getValue("key").jsonPrimitive.content)
            h.respond(firstRead, buildJsonObject { put("code", ErrorCode.KEY_DOES_NOT_EXIST) }, type = "error")

            val firstCas = h.next()
            assertCas(firstCas, from = 0, to = 3)
            h.respond(firstCas, buildJsonObject { put("code", ErrorCode.PRECONDITION_FAILED) }, type = "error")

            val secondRead = h.next()
            assertEquals("read", secondRead.type)
            h.respond(secondRead, buildJsonObject { put("value", 4) })

            val secondCas = h.next()
            assertCas(secondCas, from = 4, to = 7)
            h.respond(secondCas)

            add.await()
            assertTrue(h.sent.tryReceive().isFailure)
        }
    }

    @Test
    fun `add does not retry when a CAS result is uncertain`() = runBlocking {
        withTimeout(5000) {
            val h = NodeHarness(this)
            val counter = GCounter(h.node.kv(timeout = 30.milliseconds))
            val add = async { runCatching { counter.add(3) } }

            h.respond(h.next(), buildJsonObject { put("value", 4) })
            val cas = h.next()
            assertCas(cas, from = 4, to = 7)
            // 不回应这次 CAS，让调用方遭遇超时。

            assertTrue(add.await().exceptionOrNull() is RpcTimeoutException)
            assertTrue(withTimeoutOrNull(100.milliseconds) { h.next() } == null)
        }
    }

    @Test
    fun `add propagates definite errors other than a CAS conflict`() = runBlocking {
        withTimeout(5000) {
            val h = NodeHarness(this)
            val counter = GCounter(h.node.kv())
            val error = async { assertFailsWith<RpcException> { counter.add(3) } }

            h.respond(
                h.next(),
                buildJsonObject { put("code", ErrorCode.TEMPORARILY_UNAVAILABLE) },
                type = "error",
            )

            assertEquals(ErrorCode.TEMPORARILY_UNAVAILABLE, error.await().code)
            assertTrue(h.sent.tryReceive().isFailure)
        }
    }

    @Test
    fun `read writes a fresh barrier before reading the counter`() = runBlocking {
        withTimeout(5000) {
            val h = NodeHarness(this)
            val counter = GCounter(h.node.kv())

            val first = async { counter.read() }
            val firstBarrier = h.next()
            assertEquals("write", firstBarrier.type)
            assertNotEquals("counter", firstBarrier.body.getValue("key").jsonPrimitive.content)
            val firstToken = firstBarrier.body.getValue("value").jsonPrimitive.content
            h.respond(firstBarrier)

            val firstRead = h.next()
            assertEquals("read", firstRead.type)
            assertEquals("counter", firstRead.body.getValue("key").jsonPrimitive.content)
            h.respond(firstRead, buildJsonObject { put("value", 9) })
            assertEquals(9L, first.await())

            val second = async { counter.read() }
            val secondBarrier = h.next()
            assertEquals("write", secondBarrier.type)
            assertNotEquals(firstToken, secondBarrier.body.getValue("value").jsonPrimitive.content)
            h.respond(secondBarrier)

            val secondRead = h.next()
            h.respond(secondRead, buildJsonObject { put("value", 9) })
            assertEquals(9L, second.await())
        }
    }

    private fun assertCas(message: Envelope, from: Long, to: Long) {
        assertEquals("seq-kv", message.dest)
        assertEquals("cas", message.type)
        assertEquals("counter", message.body.getValue("key").jsonPrimitive.content)
        assertEquals(from, message.body.getValue("from").jsonPrimitive.content.toLong())
        assertEquals(to, message.body.getValue("to").jsonPrimitive.content.toLong())
        assertEquals("true", message.body.getValue("create_if_not_exists").jsonPrimitive.content)
    }
}
