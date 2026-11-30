package com.lakehouselens.delta

import java.net.URLDecoder
import java.nio.charset.StandardCharsets

/** Unique Delta file reconciliation key `(decodedPath, deletionVectorUniqueId)`. */
data class DeltaFileKey(
    val decodedPath: String,
    val deletionVectorUniqueId: String?,
)

data class DeletionVectorDescriptor(
    val storageType: String,
    val pathOrInlineDv: String,
    val offset: Int?,
    val sizeInBytes: Int,
    val cardinality: Long,
) {
    val uniqueId: String
        get() = "$storageType:$pathOrInlineDv:${offset ?: ""}"
}

data class DeltaProtocol(
    val minReaderVersion: Int,
    val minWriterVersion: Int,
    val readerFeatures: Set<String> = emptySet(),
    val writerFeatures: Set<String> = emptySet(),
)

data class DeltaMetaData(
    val id: String = "",
    val name: String? = null,
    val description: String? = null,
    val partitionColumns: List<String> = emptyList(),
    val schemaString: String? = null,
    val configuration: Map<String, String> = emptyMap(),
)

data class DeltaAddFile(
    val rawPath: String,
    val size: Long,
    val partitionValues: Map<String, String?> = emptyMap(),
    val modificationTime: Long = 0L,
    val dataChange: Boolean = true,
    val statsJson: String? = null,
    val deletionVector: DeletionVectorDescriptor? = null,
) {
    val decodedPath: String by lazy(LazyThreadSafetyMode.NONE) { DeltaPathCodec.decodePath(rawPath) }
    val key: DeltaFileKey by lazy(LazyThreadSafetyMode.NONE) {
        DeltaFileKey(decodedPath, deletionVector?.uniqueId)
    }
}

data class DeltaRemoveFile(
    val rawPath: String,
    val deletionVector: DeletionVectorDescriptor? = null,
) {
    val decodedPath: String by lazy(LazyThreadSafetyMode.NONE) { DeltaPathCodec.decodePath(rawPath) }
    val key: DeltaFileKey by lazy(LazyThreadSafetyMode.NONE) {
        DeltaFileKey(decodedPath, deletionVector?.uniqueId)
    }
}

data class DeltaCommitInfo(
    val version: Long? = null,
    val timestampMs: Long = 0L,
    val inCommitTimestampMs: Long? = null,
    val operation: String = "WRITE",
    val operationParameters: Map<String, String> = emptyMap(),
    val operationMetrics: Map<String, String> = emptyMap(),
)

data class DeltaSidecarFile(
    val path: String,
    val sizeInBytes: Long = 0L,
    val modificationTime: Long = 0L,
)

data class DeltaDomainMetadata(
    val domain: String,
    val configuration: String,
    val removed: Boolean = false,
)

data class DeltaCrcSummary(
    val version: Long,
    val tableSizeBytes: Long,
    val numFiles: Long,
    val numDeletedRecordsOpt: Long?,
    val histogramFileCounts: List<Long>?,
    val histogramTotalBytes: List<Long>?,
)

class UnsupportedDeltaProtocolException(
    val minReaderVersion: Int,
    val unsupportedFeatures: Set<String>,
) : UnsupportedOperationException(
    "Unsupported Delta protocol: minReaderVersion=$minReaderVersion, unsupported readerFeatures=$unsupportedFeatures"
)

object DeltaPathCodec {
    /** Decodes URI-encoded Delta paths while preserving literal `+` characters. */
    fun decodePath(rawPath: String): String {
        if (!rawPath.contains('%')) return rawPath
        return try {
            URLDecoder.decode(rawPath.replace("+", "%2B"), StandardCharsets.UTF_8)
        } catch (_: Exception) {
            rawPath
        }
    }
}
