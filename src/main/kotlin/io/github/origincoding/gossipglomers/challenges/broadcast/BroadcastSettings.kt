package io.github.origincoding.gossipglomers.challenges.broadcast

import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/** 广播的本地策略参数；默认值保持原行为。 */
data class BroadcastSettings(val batchDelay: Duration = 100.milliseconds) {
    init {
        require(batchDelay > Duration.ZERO) { "Broadcast batch delay must be positive" }
    }

    companion object {
        fun fromEnvironment(environment: Map<String, String> = System.getenv()): BroadcastSettings {
            val delay = environment["BROADCAST_BATCH_MS"]?.let {
                requireNotNull(it.toLongOrNull()) { "BROADCAST_BATCH_MS must be an integer" }
            } ?: 100L
            return BroadcastSettings(delay.milliseconds)
        }
    }
}
