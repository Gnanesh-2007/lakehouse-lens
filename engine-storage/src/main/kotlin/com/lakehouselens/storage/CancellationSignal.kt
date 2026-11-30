package com.lakehouselens.storage

import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean

/** Thrown when a user or background progress indicator cancels an active table inspection. */
class OperationCancelledException(message: String = "Operation cancelled") : RuntimeException(message)

/** Cooperative cancellation token checked across I/O, manifest streaming, and log replay loops. */
interface CancellationSignal {
    fun isCancelled(): Boolean

    fun onCancel(listener: () -> Unit): AutoCloseable = AutoCloseable {}

    fun throwIfCancelled() {
        if (isCancelled() || Thread.currentThread().isInterrupted) {
            throw OperationCancelledException()
        }
    }

    object None : CancellationSignal {
        override fun isCancelled(): Boolean = false
        override fun throwIfCancelled() {
            if (Thread.currentThread().isInterrupted) {
                throw OperationCancelledException()
            }
        }
    }
}

/**
 * Thread-safe [CancellationSignal] backed by an [AtomicBoolean] with immediate listener callbacks
 * to abort stalled network streams mid-read.
 */
class AtomicCancellationSignal : CancellationSignal {
    private val cancelled = AtomicBoolean(false)
    private val listeners = CopyOnWriteArrayList<() -> Unit>()

    fun cancel() {
        if (cancelled.compareAndSet(false, true)) {
            for (listener in listeners) {
                runCatching { listener() }
            }
            listeners.clear()
        }
    }

    override fun onCancel(listener: () -> Unit): AutoCloseable {
        if (cancelled.get()) {
            runCatching { listener() }
            return AutoCloseable {}
        }
        listeners.add(listener)
        if (cancelled.get() && listeners.remove(listener)) {
            runCatching { listener() }
        }
        return AutoCloseable { listeners.remove(listener) }
    }

    override fun isCancelled(): Boolean = cancelled.get()
}
