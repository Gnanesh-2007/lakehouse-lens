package com.lakehouselens.model

import java.util.Arrays

/**
 * Partition identity scoped by [specId] so evolved partition specs are never merged
 * even when their textual representation happens to look similar.
 */
data class PartitionKey(
    val specId: Int,
    val displayValue: String,
)

/** Content category stored per entry inside [FileColumnarStore]. */
enum class FileContentType(val code: Byte) {
    DATA(0),
    POS_DELETE(1),
    EQ_DELETE(2);

    companion object {
        fun fromCode(code: Byte): FileContentType = when (code) {
            DATA.code -> DATA
            POS_DELETE.code -> POS_DELETE
            EQ_DELETE.code -> EQ_DELETE
            else -> DATA
        }
    }
}

/** Exact streaming partition totals accumulated across all files, even in sampled mode. */
data class StreamingPartitionStats(
    val partition: PartitionKey,
    val dataFileCount: Long,
    val dataBytes: Long,
    val smallDataFileCount: Long,
    val deleteOverlayCount: Long,
    val bucketCounts: LongArray = LongArray(SizeBucket.entries.size),
    val bucketBytes: LongArray = LongArray(SizeBucket.entries.size),
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is StreamingPartitionStats) return false
        return partition == other.partition &&
            dataFileCount == other.dataFileCount &&
            dataBytes == other.dataBytes &&
            smallDataFileCount == other.smallDataFileCount &&
            deleteOverlayCount == other.deleteOverlayCount &&
            bucketCounts.contentEquals(other.bucketCounts) &&
            bucketBytes.contentEquals(other.bucketBytes)
    }

    override fun hashCode(): Int {
        var result = partition.hashCode()
        result = 31 * result + dataFileCount.hashCode()
        result = 31 * result + dataBytes.hashCode()
        result = 31 * result + smallDataFileCount.hashCode()
        result = 31 * result + deleteOverlayCount.hashCode()
        result = 31 * result + bucketCounts.contentHashCode()
        result = 31 * result + bucketBytes.contentHashCode()
        return result
    }
}

/** Exact streaming totals accumulated across every observed file in a single pass. */
data class StreamingFileAggregates(
    val bucketCounts: LongArray,
    val bucketBytes: LongArray,
    val partitionStats: List<StreamingPartitionStats>,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is StreamingFileAggregates) return false
        return bucketCounts.contentEquals(other.bucketCounts) &&
            bucketBytes.contentEquals(other.bucketBytes) &&
            partitionStats == other.partitionStats
    }

    override fun hashCode(): Int {
        var result = bucketCounts.contentHashCode()
        result = 31 * result + bucketBytes.contentHashCode()
        result = 31 * result + partitionStats.hashCode()
        return result
    }
}

/**
 * Memory-compact struct-of-arrays container for table files.
 *
 * Avoids allocating per-file JVM DTOs on 200k-5M file tables. Retains up to [maxExactFiles]
 * entries in primitive parallel arrays and falls back to [sampled] mode beyond the cap while
 * keeping exact observed counters and streaming aggregates across every file seen.
 */
class FileColumnarStore internal constructor(
    val storedCount: Int,
    val maxExactFiles: Int,
    val sampled: Boolean,
    val totalObservedFiles: Long,
    val totalObservedBytes: Long,
    /**
     * Sum of row counts over the DATA files whose count is known. This is a TOTAL only when
     * [recordsComplete] is true; otherwise it is a partial sum (for example when Delta checkpoint
     * `add.stats` were not read) and must not be shown or used as the table's row count.
     */
    val totalObservedRecords: Long,
    /** Number of DATA files whose row count was available in metadata. */
    val dataFilesWithKnownRecords: Long,
    val totalObservedDataFiles: Long,
    val totalObservedDataBytes: Long,
    val totalObservedPosDeleteFiles: Long,
    val totalObservedEqDeleteFiles: Long,
    val totalObservedDeletionVectors: Long,
    val totalObservedDeletedRows: Long,
    val sizes: LongArray,
    val recordCounts: LongArray,
    val partitionIds: IntArray,
    val specIds: IntArray,
    val prefixIds: IntArray,
    val suffixes: Array<String>,
    val addedSnapshotIds: LongArray,
    val deletedRows: LongArray,
    val deleteFileCounts: IntArray,
    val contentTypes: ByteArray,
    val prefixes: List<String>,
    val partitions: List<PartitionKey>,
    val streamingAggregates: StreamingFileAggregates,
) {
    /** True when every DATA file reported a row count, so [totalObservedRecords] is the exact table total. */
    val recordsComplete: Boolean
        get() = dataFilesWithKnownRecords == totalObservedDataFiles

    /** The exact table row count, or `null` when some files had no row count in metadata. */
    val knownRecordsOrNull: Long?
        get() = if (recordsComplete) totalObservedRecords else null

    fun pathAt(index: Int): String {
        val prefix = prefixes[prefixIds[index]]
        val suffix = suffixes[index]
        return if (prefix.isEmpty()) suffix else "$prefix/$suffix"
    }

    fun partitionAt(index: Int): PartitionKey = partitions[partitionIds[index]]

    fun contentTypeAt(index: Int): FileContentType = FileContentType.fromCode(contentTypes[index])

    companion object {
        fun empty(maxExactFiles: Int = DEFAULT_MAX_EXACT_FILES): FileColumnarStore =
            FileColumnarStoreBuilder(maxExactFiles).build()

        const val DEFAULT_MAX_EXACT_FILES: Int = 250_000
    }
}

/**
 * Single-pass streaming builder for [FileColumnarStore].
 */
class FileColumnarStoreBuilder(
    private val maxExactFiles: Int = FileColumnarStore.DEFAULT_MAX_EXACT_FILES,
) {
    private var capacity = 256.coerceAtMost(maxExactFiles.coerceAtLeast(16))
    private var storedCount = 0
    private var sampled = false

    private var totalObservedFiles = 0L
    private var totalObservedBytes = 0L
    private var totalObservedRecords = 0L
    private var dataFilesWithKnownRecords = 0L
    private var totalObservedDataFiles = 0L
    private var totalObservedDataBytes = 0L
    private var totalObservedPosDeleteFiles = 0L
    private var totalObservedEqDeleteFiles = 0L
    private var totalObservedDeletionVectors = 0L
    private var totalObservedDeletedRows = 0L

    private var sizes = LongArray(capacity)
    private var recordCounts = LongArray(capacity)
    private var partitionIds = IntArray(capacity)
    private var specIds = IntArray(capacity)
    private var prefixIds = IntArray(capacity)
    private var suffixes = Array(capacity) { "" }
    private var addedSnapshotIds = LongArray(capacity)
    private var deletedRows = LongArray(capacity)
    private var deleteFileCounts = IntArray(capacity)
    private var contentTypes = ByteArray(capacity)

    private val prefixList = ArrayList<String>()
    private val prefixMap = HashMap<String, Int>()
    private val partitionList = ArrayList<PartitionKey>()
    private val partitionMap = HashMap<PartitionKey, Int>()

    private val bucketCounts = LongArray(SizeBucket.entries.size)
    private val bucketBytes = LongArray(SizeBucket.entries.size)

    private class MutablePartitionAcc(val partition: PartitionKey) {
        var dataFileCount = 0L
        var dataBytes = 0L
        var smallDataFileCount = 0L
        var deleteOverlayCount = 0L
        val bucketCounts = LongArray(SizeBucket.entries.size)
        val bucketBytes = LongArray(SizeBucket.entries.size)
    }

    private val partitionAccs = HashMap<PartitionKey, MutablePartitionAcc>()

    /**
     * Appends one file entry in streaming fashion.
     *
     * Note: [recordCount] and [deletedRowCount] may be `-1L` when unavailable in metadata.
     */
    fun append(
        path: String,
        sizeBytes: Long,
        recordCount: Long = -1L,
        specId: Int = 0,
        partitionDisplay: String = "",
        addedSnapshotId: Long = -1L,
        deletedRowCount: Long = 0L,
        deleteOverlayCount: Int = 0,
        hasDeletionVector: Boolean = false,
        contentType: FileContentType = FileContentType.DATA,
    ) {
        totalObservedFiles++
        totalObservedBytes += sizeBytes.coerceAtLeast(0L)
        if (deletedRowCount > 0L) {
            totalObservedDeletedRows += deletedRowCount
        }
        if (hasDeletionVector) {
            totalObservedDeletionVectors++
        }

        val partKey = PartitionKey(specId, partitionDisplay)
        val acc = partitionAccs.getOrPut(partKey) { MutablePartitionAcc(partKey) }

        when (contentType) {
            FileContentType.DATA -> {
                totalObservedDataFiles++
                totalObservedDataBytes += sizeBytes.coerceAtLeast(0L)
                // Row counts are summed over DATA files only (delete files carry their own record
                // counts, which are deleted rows, not table rows). A count of 0 is a known count.
                if (recordCount >= 0L) {
                    dataFilesWithKnownRecords++
                    totalObservedRecords += recordCount
                }
                val bucketIdx = SizeBucket.fromBytes(sizeBytes).ordinal
                bucketCounts[bucketIdx]++
                bucketBytes[bucketIdx] += sizeBytes.coerceAtLeast(0L)

                acc.dataFileCount++
                acc.dataBytes += sizeBytes.coerceAtLeast(0L)
                acc.bucketCounts[bucketIdx]++
                acc.bucketBytes[bucketIdx] += sizeBytes.coerceAtLeast(0L)
                if (sizeBytes < SizeBucket.MEDIUM_16_TO_64MB.minBytesInclusive) {
                    acc.smallDataFileCount++
                }
                acc.deleteOverlayCount += deleteOverlayCount.coerceAtLeast(0).toLong()
            }
            FileContentType.POS_DELETE -> {
                totalObservedPosDeleteFiles++
                acc.deleteOverlayCount++
            }
            FileContentType.EQ_DELETE -> {
                totalObservedEqDeleteFiles++
                acc.deleteOverlayCount++
            }
        }

        if (storedCount >= maxExactFiles) {
            sampled = true
            return
        }

        ensureCapacity(storedCount + 1)

        val splitIdx = path.lastIndexOf('/')
        val prefix = if (splitIdx > 0) path.substring(0, splitIdx) else ""
        val suffix = if (splitIdx >= 0 && splitIdx + 1 < path.length) path.substring(splitIdx + 1) else path

        val prefixId = prefixMap.getOrPut(prefix) {
            prefixList.add(prefix)
            prefixList.size - 1
        }
        val partitionId = partitionMap.getOrPut(partKey) {
            partitionList.add(partKey)
            partitionList.size - 1
        }

        val i = storedCount++
        sizes[i] = sizeBytes
        recordCounts[i] = recordCount
        partitionIds[i] = partitionId
        specIds[i] = specId
        prefixIds[i] = prefixId
        suffixes[i] = suffix
        addedSnapshotIds[i] = addedSnapshotId
        deletedRows[i] = deletedRowCount
        deleteFileCounts[i] = deleteOverlayCount
        contentTypes[i] = contentType.code
    }

    private fun ensureCapacity(needed: Int) {
        if (needed <= capacity) return
        val newCap = (capacity * 2).coerceAtMost(maxExactFiles).coerceAtLeast(needed)
        sizes = Arrays.copyOf(sizes, newCap)
        recordCounts = Arrays.copyOf(recordCounts, newCap)
        partitionIds = Arrays.copyOf(partitionIds, newCap)
        specIds = Arrays.copyOf(specIds, newCap)
        prefixIds = Arrays.copyOf(prefixIds, newCap)
        suffixes = Arrays.copyOf(suffixes, newCap)
        addedSnapshotIds = Arrays.copyOf(addedSnapshotIds, newCap)
        deletedRows = Arrays.copyOf(deletedRows, newCap)
        deleteFileCounts = Arrays.copyOf(deleteFileCounts, newCap)
        contentTypes = Arrays.copyOf(contentTypes, newCap)
        capacity = newCap
    }

    fun build(): FileColumnarStore {
        val partStats = partitionAccs.values.map {
            StreamingPartitionStats(
                partition = it.partition,
                dataFileCount = it.dataFileCount,
                dataBytes = it.dataBytes,
                smallDataFileCount = it.smallDataFileCount,
                deleteOverlayCount = it.deleteOverlayCount,
                bucketCounts = it.bucketCounts.copyOf(),
                bucketBytes = it.bucketBytes.copyOf(),
            )
        }
        return FileColumnarStore(
            storedCount = storedCount,
            maxExactFiles = maxExactFiles,
            sampled = sampled,
            totalObservedFiles = totalObservedFiles,
            totalObservedBytes = totalObservedBytes,
            totalObservedRecords = totalObservedRecords,
            dataFilesWithKnownRecords = dataFilesWithKnownRecords,
            totalObservedDataFiles = totalObservedDataFiles,
            totalObservedDataBytes = totalObservedDataBytes,
            totalObservedPosDeleteFiles = totalObservedPosDeleteFiles,
            totalObservedEqDeleteFiles = totalObservedEqDeleteFiles,
            totalObservedDeletionVectors = totalObservedDeletionVectors,
            totalObservedDeletedRows = totalObservedDeletedRows,
            sizes = Arrays.copyOf(sizes, storedCount),
            recordCounts = Arrays.copyOf(recordCounts, storedCount),
            partitionIds = Arrays.copyOf(partitionIds, storedCount),
            specIds = Arrays.copyOf(specIds, storedCount),
            prefixIds = Arrays.copyOf(prefixIds, storedCount),
            suffixes = Arrays.copyOf(suffixes, storedCount),
            addedSnapshotIds = Arrays.copyOf(addedSnapshotIds, storedCount),
            deletedRows = Arrays.copyOf(deletedRows, storedCount),
            deleteFileCounts = Arrays.copyOf(deleteFileCounts, storedCount),
            contentTypes = Arrays.copyOf(contentTypes, storedCount),
            prefixes = prefixList.toList(),
            partitions = partitionList.toList(),
            streamingAggregates = StreamingFileAggregates(
                bucketCounts = bucketCounts.copyOf(),
                bucketBytes = bucketBytes.copyOf(),
                partitionStats = partStats,
            ),
        )
    }
}
