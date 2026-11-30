package com.lakehouselens.storage

import java.io.ByteArrayInputStream
import java.io.InputStream
import java.nio.file.Path
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutorService

/** Single object/file entry returned by [TableStorage.list] and [TableStorage.listLimited]. */
data class StorageEntry(
    val path: String,
    val name: String,
    val sizeBytes: Long,
    val isDirectory: Boolean,
)

/**
 * Format-agnostic, Hadoop-free storage abstraction supporting local `java.nio` files
 * and AWS S3 / MinIO / Cloudflare R2 via `url-connection-client`.
 */
interface TableStorage : AutoCloseable {
    val rootUri: String
    val scopeKey: String
    val pathRebaser: PathRebaser
    val diskCache: DiskMetadataCache?

    fun withRecordedLocations(recordedLocations: List<String>): TableStorage

    fun readBytes(path: String, cancellation: CancellationSignal = CancellationSignal.None): ByteArray

    fun readRange(
        path: String,
        offset: Long,
        length: Int,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): ByteArray

    fun fileSize(path: String, cancellation: CancellationSignal = CancellationSignal.None): Long

    fun exists(path: String, cancellation: CancellationSignal = CancellationSignal.None): Boolean

    fun list(prefix: String, cancellation: CancellationSignal = CancellationSignal.None): List<StorageEntry>

    /**
     * Bounded directory/prefix listing so existence probes never list 100k+ files.
     */
    fun listLimited(
        prefix: String,
        maxEntries: Int,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): List<StorageEntry>

    fun openStream(path: String, cancellation: CancellationSignal = CancellationSignal.None): InputStream =
        ByteArrayInputStream(readBytes(path, cancellation))

    /**
     * Ensures [path] is accessible as a local [Path] (zero-copy for local files; cached for remote).
     */
    fun materializeLocalFile(path: String, cancellation: CancellationSignal = CancellationSignal.None): Path

    fun readBytesAsync(
        path: String,
        executor: ExecutorService,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): CompletableFuture<ByteArray> =
        CompletableFuture.supplyAsync({ readBytes(path, cancellation) }, executor)
}
