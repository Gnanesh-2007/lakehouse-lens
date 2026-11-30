package com.lakehouselens.storage

/**
 * Fast, bounded probe detecting Iceberg (`metadata/`) and Delta Lake (`_delta_log/`) tables
 * without listing large directories. Supports Databricks UniForm tables that expose both.
 *
 * S3/object stores return 403 Access Denied (instead of 404) on missing keys when the caller lacks
 * `s3:ListBucket` permission. Individual optional probes treat `StorageAccessDeniedException` as
 * inconclusive rather than failing before checking alternative markers; only when all probes fail
 * with 403 does the access-denied exception surface.
 */
data class DetectedFormats(
    val hasIceberg: Boolean,
    val hasDelta: Boolean,
) {
    val isUniForm: Boolean get() = hasIceberg && hasDelta
    val isEmpty: Boolean get() = !hasIceberg && !hasDelta
}

object StorageDetector {
    fun detect(
        storage: TableStorage,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): DetectedFormats {
        cancellation.throwIfCancelled()

        var lastAccessDenied: StorageAccessDeniedException? = null

        fun safeExists(path: String): Boolean = try {
            storage.exists(path, cancellation)
        } catch (e: StorageAccessDeniedException) {
            lastAccessDenied = e
            false
        }

        fun safeList(prefix: String, maxEntries: Int): List<StorageEntry> = try {
            storage.listLimited(prefix, maxEntries = maxEntries, cancellation = cancellation)
        } catch (e: StorageAccessDeniedException) {
            lastAccessDenied = e
            emptyList()
        }

        val hasDelta = safeExists("_delta_log/_last_checkpoint") ||
            safeExists("_delta_log/00000000000000000000.json") ||
            safeList("_delta_log", maxEntries = 5).any { entry ->
                entry.name.endsWith(".json") ||
                    entry.name.endsWith(".parquet") ||
                    entry.name == "_last_checkpoint"
            }

        cancellation.throwIfCancelled()

        val hasIceberg = safeExists("metadata/version-hint.text") ||
            safeExists("metadata/v1.metadata.json") ||
            safeList("metadata", maxEntries = 10).any { entry ->
                entry.name.endsWith(".metadata.json") ||
                    entry.name.endsWith(".metadata.json.gz") ||
                    entry.name.endsWith(".avro")
            }

        if (!hasDelta && !hasIceberg && lastAccessDenied != null) {
            throw lastAccessDenied!!
        }

        return DetectedFormats(hasIceberg = hasIceberg, hasDelta = hasDelta)
    }
}
