package com.lakehouselens.storage

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

data class CacheStats(
    val entryCount: Int,
    val totalBytes: Long,
    val hits: Long,
    val misses: Long,
)

/**
 * Bounded-size LRU disk cache for lakehouse metadata artifacts.
 *
 * Cache key & immutability discipline:
 * - Mutable pointers (`_last_checkpoint`, `version-hint.text`, listings) are NEVER cached.
 * - Globally unique UUID artifacts (Iceberg `.avro` manifests, UUID-named `.metadata.json(.gz)`,
 *   Delta V2 UUID checkpoints & `_sidecars/`) are immutable by path alone.
 * - Versioned Delta log artifacts (`000...0.json`, `.crc`, `.compacted.json`, V1 `.checkpoint.parquet`)
 *   are immutable ONLY within one incarnation of a table, so they MUST include a non-null
 *   [contentFingerprint] (ETag / size / mtime) to prevent stale hits after drop-and-recreate.
 * - Exposes [clearCache] for PII hygiene and cleans any volatile temp files deterministically.
 */
class DiskMetadataCache(
    val cacheDir: Path,
    val maxBytes: Long = DEFAULT_MAX_BYTES,
) {
    private data class Entry(
        val key: String,
        val file: Path,
        val sizeBytes: Long,
        var lastAccessNanos: Long,
    )

    private val lock = ReentrantLock()
    private val entries = LinkedHashMap<String, Entry>(64, 0.75f, true)
    private var totalBytes = 0L
    private val hits = AtomicLong(0L)
    private val misses = AtomicLong(0L)

    init {
        Files.createDirectories(cacheDir)
        purgeLeftoverVolatileTempFiles()
        rebuildIndexFromDisk()
    }

    fun getOrLoadBytes(
        scopeKey: String,
        logicalPath: String,
        contentFingerprint: String? = null,
        loader: () -> ByteArray,
    ): ByteArray {
        val cacheKey = buildCacheKey(scopeKey, logicalPath, contentFingerprint)
        if (cacheKey == null) {
            misses.incrementAndGet()
            return loader()
        }
        val cached = getCachedPathByKey(cacheKey)
        if (cached != null) {
            return Files.readAllBytes(cached)
        }
        val bytes = loader()
        putBytesByKey(cacheKey, bytes)
        return bytes
    }

    fun getOrLoadFile(
        scopeKey: String,
        logicalPath: String,
        contentFingerprint: String? = null,
        onVolatileTempCreated: ((Path) -> Unit)? = null,
        loader: (Path) -> Unit,
    ): Path {
        val cacheKey = buildCacheKey(scopeKey, logicalPath, contentFingerprint)
        if (cacheKey == null) {
            misses.incrementAndGet()
            val tempFile = Files.createTempFile(cacheDir, "volatile-", ".tmp")
            tempFile.toFile().deleteOnExit()
            onVolatileTempCreated?.invoke(tempFile)
            try {
                loader(tempFile)
            } catch (e: Throwable) {
                Files.deleteIfExists(tempFile)
                throw e
            }
            return tempFile
        }
        val existing = getCachedPathByKey(cacheKey)
        if (existing != null) {
            return existing
        }
        val target = cachePathForKey(cacheKey)
        Files.createDirectories(target.parent)
        val tmp = Files.createTempFile(target.parent, cacheKey, ".part")
        try {
            loader(tmp)
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
            } catch (_: Exception) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING)
            }
        } catch (e: Throwable) {
            Files.deleteIfExists(tmp)
            throw e
        }
        val size = Files.size(target)
        recordEntry(cacheKey, target, size)
        return target
    }

    fun getCachedPath(
        scopeKey: String,
        logicalPath: String,
        contentFingerprint: String? = null,
    ): Path? {
        val cacheKey = buildCacheKey(scopeKey, logicalPath, contentFingerprint) ?: return null
        return getCachedPathByKey(cacheKey)
    }

    fun putBytes(
        scopeKey: String,
        logicalPath: String,
        bytes: ByteArray,
        contentFingerprint: String? = null,
    ): Path? {
        val cacheKey = buildCacheKey(scopeKey, logicalPath, contentFingerprint) ?: return null
        return putBytesByKey(cacheKey, bytes)
    }

    fun clearCache() {
        lock.withLock {
            entries.clear()
            totalBytes = 0L
            if (Files.exists(cacheDir)) {
                Files.walk(cacheDir).use { stream ->
                    stream.sorted(Comparator.reverseOrder())
                        .filter { it != cacheDir }
                        .forEach { Files.deleteIfExists(it) }
                }
            }
        }
    }

    fun stats(): CacheStats = lock.withLock {
        CacheStats(
            entryCount = entries.size,
            totalBytes = totalBytes,
            hits = hits.get(),
            misses = misses.get(),
        )
    }

    private fun buildCacheKey(
        scopeKey: String,
        logicalPath: String,
        contentFingerprint: String?,
    ): String? {
        if (isGloballyImmutableUuidArtifact(logicalPath)) {
            return if (contentFingerprint.isNullOrBlank()) {
                sha256("$scopeKey|$logicalPath")
            } else {
                sha256("$scopeKey|$logicalPath|$contentFingerprint")
            }
        }
        if (isVersionedDeltaArtifact(logicalPath)) {
            val fp = contentFingerprint?.trim()?.takeIf { it.isNotEmpty() } ?: return null
            return sha256("$scopeKey|$logicalPath|$fp")
        }
        return null
    }

    private fun getCachedPathByKey(key: String): Path? {
        lock.withLock {
            val entry = entries[key]
            if (entry != null && Files.exists(entry.file)) {
                entry.lastAccessNanos = System.nanoTime()
                hits.incrementAndGet()
                return entry.file
            }
            if (entry != null) {
                entries.remove(key)
                totalBytes = (totalBytes - entry.sizeBytes).coerceAtLeast(0L)
            }
            misses.incrementAndGet()
            return null
        }
    }

    private fun putBytesByKey(key: String, bytes: ByteArray): Path? {
        if (bytes.size.toLong() > maxBytes) return null
        val target = cachePathForKey(key)
        Files.createDirectories(target.parent)
        val tmp = Files.createTempFile(target.parent, key, ".part")
        try {
            Files.write(tmp, bytes)
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING)
        } catch (e: Exception) {
            Files.deleteIfExists(tmp)
            throw e
        }
        recordEntry(key, target, bytes.size.toLong())
        return target
    }

    private fun recordEntry(key: String, target: Path, size: Long) {
        lock.withLock {
            val prev = entries.remove(key)
            if (prev != null) {
                totalBytes = (totalBytes - prev.sizeBytes).coerceAtLeast(0L)
            }
            entries[key] = Entry(key, target, size, System.nanoTime())
            totalBytes += size
            evictIfNeeded()
        }
    }

    private fun evictIfNeeded() {
        val iterator = entries.entries.iterator()
        while (totalBytes > maxBytes && iterator.hasNext()) {
            val eldest = iterator.next().value
            iterator.remove()
            totalBytes = (totalBytes - eldest.sizeBytes).coerceAtLeast(0L)
            Files.deleteIfExists(eldest.file)
        }
    }

    private fun purgeLeftoverVolatileTempFiles() {
        if (!Files.exists(cacheDir)) return
        Files.list(cacheDir).use { stream ->
            stream.filter { p ->
                val name = p.fileName.toString()
                Files.isRegularFile(p) && name.startsWith("volatile-") && name.endsWith(".tmp")
            }.forEach { Files.deleteIfExists(it) }
        }
    }

    private fun rebuildIndexFromDisk() {
        if (!Files.exists(cacheDir)) return
        lock.withLock {
            Files.walk(cacheDir).use { stream ->
                stream.filter { Files.isRegularFile(it) && it.fileName.toString().endsWith(".bin") }
                    .forEach { file ->
                        val name = file.fileName.toString().removeSuffix(".bin")
                        val size = Files.size(file)
                        val mtime = Files.getLastModifiedTime(file).toMillis()
                        entries[name] = Entry(name, file, size, mtime * 1_000_000L)
                        totalBytes += size
                    }
            }
            evictIfNeeded()
        }
    }

    private fun cachePathForKey(key: String): Path {
        val shard = key.substring(0, 2)
        return cacheDir.resolve(shard).resolve("$key.bin")
    }

    companion object {
        const val DEFAULT_MAX_BYTES: Long = 512L * 1024L * 1024L

        private val DELTA_IMMUTABLE_COMMIT_REGEX = Regex("""(^|.*/)(\d{20})(\.\d{20})?\.(json|crc|compacted\.json)$""")
        private val DELTA_V2_UUID_CKPT_REGEX = Regex("""(^|.*/)(\d{20})\.checkpoint\.[0-9a-f-]{8,}\.(parquet|json)$""")
        private val ICEBERG_UUID_METADATA_REGEX = Regex("""(^|.*/)\d+-[0-9a-f-]{8,}\.metadata\.json(\.gz)?$""")

        /**
         * Globally immutable UUID/random-named artifacts that can safely be cached across table incarnations.
         */
        fun isGloballyImmutableUuidArtifact(path: String): Boolean {
            val norm = path.replace('\\', '/').lowercase()
            val fileName = norm.substringAfterLast('/')
            if (fileName == "_last_checkpoint" || fileName == "version-hint.text") {
                return false
            }
            return when {
                norm.endsWith(".avro") -> true
                ICEBERG_UUID_METADATA_REGEX.matches(norm) -> true
                DELTA_V2_UUID_CKPT_REGEX.matches(norm) -> true
                norm.contains("/_sidecars/") && norm.endsWith(".parquet") -> true
                else -> false
            }
        }

        /**
         * Version-numbered artifacts (`000...0.json`, V1 checkpoints, non-UUID `vN.metadata.json`)
         * that require an ETag/size fingerprint to avoid serving stale files if a table is recreated.
         */
        fun isVersionedDeltaArtifact(path: String): Boolean {
            val norm = path.replace('\\', '/').lowercase()
            val fileName = norm.substringAfterLast('/')
            if (fileName == "_last_checkpoint" || fileName == "version-hint.text") {
                return false
            }
            if (isGloballyImmutableUuidArtifact(norm)) return false
            return when {
                DELTA_IMMUTABLE_COMMIT_REGEX.matches(norm) -> true
                norm.contains(".checkpoint.") && (norm.endsWith(".parquet") || norm.endsWith(".json")) -> true
                norm.endsWith(".metadata.json") || norm.endsWith(".metadata.json.gz") -> true
                else -> false
            }
        }

        /**
         * Returns true if [path] is cacheable (either globally unique or versioned with a content fingerprint).
         */
        fun isImmutableArtifact(path: String): Boolean =
            isGloballyImmutableUuidArtifact(path) || isVersionedDeltaArtifact(path)

        private fun sha256(input: String): String {
            val digest = MessageDigest.getInstance("SHA-256").digest(input.toByteArray(Charsets.UTF_8))
            return digest.joinToString("") { "%02x".format(it) }
        }
    }
}
