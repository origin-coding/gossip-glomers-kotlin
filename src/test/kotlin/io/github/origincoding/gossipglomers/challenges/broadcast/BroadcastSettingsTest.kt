package io.github.origincoding.gossipglomers.challenges.broadcast

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.time.Duration.Companion.milliseconds

class BroadcastSettingsTest {
    @Test
    fun `defaults to 100 milliseconds`() {
        assertEquals(100.milliseconds, BroadcastSettings.fromEnvironment(emptyMap()).batchDelay)
    }

    @Test
    fun `reads batch delay from environment`() {
        assertEquals(50.milliseconds, BroadcastSettings.fromEnvironment(mapOf("BROADCAST_BATCH_MS" to "50")).batchDelay)
    }

    @Test
    fun `rejects invalid batch delay`() {
        assertFailsWith<IllegalArgumentException> {
            BroadcastSettings.fromEnvironment(mapOf("BROADCAST_BATCH_MS" to "abc"))
        }
        assertFailsWith<IllegalArgumentException> {
            BroadcastSettings.fromEnvironment(mapOf("BROADCAST_BATCH_MS" to "0"))
        }
        assertFailsWith<IllegalArgumentException> {
            BroadcastSettings.fromEnvironment(mapOf("BROADCAST_BATCH_MS" to "-5"))
        }
    }
}
