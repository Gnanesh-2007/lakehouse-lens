package com.lakehouselens.storage

import java.io.BufferedInputStream
import java.io.InputStream
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import kotlin.io.path.isDirectory
import kotlin.io.path.name

/**
 * Pure `java.nio.file` storage implementation (zero Hadoop `winutils.exe`, zero IntelliJ VFS overhead).
 */
class LocalFileStorage(
    val rootPath: Path,
    override val diskCache: DiskMetadataCache? = null,
    override val pathRebaser: PathRebaser = PathRebaser(rootPath.toUri().toString()),
) : TableStorage {

    override val rootUri: String = PathRebaser.normalizeUriOrPath(rootPath.toAbsolutePath().normalize().toUri().toString()).trimEnd('/')
    override val scopeKey: String = "local:$rootUri"

    override fun withRecordedLocations(recordedLocations: List<String>): TableStorage =
        LocalFileStorage(rootPath, diskCache, pathRebaser.withAdditionalLocations(recordedLocations))

    override fun readBytes(path: String, cancellation: CancellationSignal): ByteArray {
        cancellation.throwIfCancelled()
        val resolved = resolveLocalPath(path)
        return Files.readAllBytes(resolved)
    }

    override fun readRange(path: String, offset: Long, length: Int, cancellation: CancellationSignal): ByteArray {
        cancellation.throwIfCancelled()
        if (length <= 0) return ByteArray(0)
        val resolved = resolveLocalPath(path)
        FileChannel.open(resolved, StandardOpenOption.READ).use { channel ->
            val available = (channel.size() - offset).coerceAtLeast(0L)
            val toRead = minOf(length.toLong(), available).toInt()
            if (toRead <= 0) return ByteArray(0)
            val buf = ByteBuffer.allocate(toRead)
            var pos = offset
            while (buf.hasRemaining()) {
                cancellation.throwIfCancelled()
                val read = channel.read(buf, pos)
                if (read <= 0) break
                pos += read
            }
            return buf.array().copyOf(buf.position())
        }
    }

    override fun fileSize(path: String, cancellation: CancellationSignal): Long {
        cancellation.throwIfCancelled()
        return Files.size(resolveLocalPath(path))
    }

    override fun exists(path: String, cancellation: CancellationSignal): Boolean {
        cancellation.throwIfCancelled()
        val resolved = resolveLocalPath(path)
        return Files.exists(resolved)
    }

    override fun list(prefix: String, cancellation: CancellationSignal): List<StorageEntry> =
        listInternal(prefix, maxEntries = Int.MAX_VALUE, cancellation = cancellation)

    override fun listLimited(prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry> =
        listInternal(prefix, maxEntries = maxEntries, cancellation = cancellation)

    override fun openStream(path: String, cancellation: CancellationSignal): InputStream {
        cancellation.throwIfCancelled()
        return BufferedInputStream(Files.newInputStream(resolveLocalPath(path)))
    }

    override fun materializeLocalFile(path: String, cancellation: CancellationSignal): Path {
        cancellation.throwIfCancelled()
        return resolveLocalPath(path)
    }

    override fun close() {
        // Nothing to close for local java.nio filesystem
    }

    private fun listInternal(
        prefix: String,
        maxEntries: Int,
        cancellation: CancellationSignal,
    ): List<StorageEntry> {
        cancellation.throwIfCancelled()
        val dir = resolveLocalPath(prefix)
        if (!Files.exists(dir) || !Files.isDirectory(dir)) {
            return emptyList()
        }
        val relPrefix = pathRebaser.toRelative(prefix).trim('/')
        val results = ArrayList<StorageEntry>()
        Files.list(dir).use { stream ->
            val iter = stream.iterator()
            while (iter.hasNext() && results.size < maxEntries) {
                cancellation.throwIfCancelled()
                val p = iter.next()
                val isDir = p.isDirectory()
                val entryRel = if (relPrefix.isEmpty()) p.name else "$relPrefix/${p.name}"
                results += StorageEntry(
                    path = entryRel,
                    name = p.name,
                    sizeBytes = if (isDir) 0L else Files.size(p),
                    isDirectory = isDir,
                )
            }
        }
        return results
    }

    fun resolveLocalPath(path: String): Path {
        val rel = pathRebaser.toRelative(path)
        if (rel.isEmpty()) return rootPath
        PathRebaser.toLocalPathOrNull(rel)?.let { direct ->
            if (direct.isAbsolute) return direct.normalize()
        }
        return rootPath.resolve(rel).normalize()
    }
}
