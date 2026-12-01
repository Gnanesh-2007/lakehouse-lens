package com.lakehouselens.model

import java.util.BitSet

private const val MB = 1024L * 1024L

/** Standard file-size classification buckets for small-file bloat diagnostics and heatmaps. */
enum class SizeBucket(
    val label: String,
    val minBytesInclusive: Long,
    val maxBytesExclusive: Long,
) {
    TINY_LT_1MB("< 1 MB", 0L, 1L * MB),
    SMALL_1_TO_16MB("1 - 16 MB", 1L * MB, 16L * MB),
    MEDIUM_16_TO_64MB("16 - 64 MB", 16L * MB, 64L * MB),
    GOOD_64_TO_256MB("64 - 256 MB", 64L * MB, 256L * MB),
    LARGE_GT_256MB("> 256 MB", 256L * MB, Long.MAX_VALUE);

    companion object {
        fun fromBytes(bytes: Long): SizeBucket = when {
            bytes < 1L * MB -> TINY_LT_1MB
            bytes < 16L * MB -> SMALL_1_TO_16MB
            bytes < 64L * MB -> MEDIUM_16_TO_64MB
            bytes < 256L * MB -> GOOD_64_TO_256MB
            else -> LARGE_GT_256MB
        }
    }
}

/** Delete-file and deletion-vector impact metrics for a snapshot. */
data class DeleteOverheadSummary(
    val positionDeleteFiles: Long,
    val equalityDeleteFiles: Long,
    val deletionVectorCount: Long,
    val exactDeletedRows: Long?,
    val estimatedAffectedDataFiles: Long,
    val isEstimate: Boolean,
    val note: String,
)

/** Per-partition skew metrics scoped strictly to a single [specId]. */
data class PartitionSkewEntry(
    val specId: Int,
    val partitionDisplay: String,
    val fileCount: Long,
    val totalBytes: Long,
    val smallFileCount: Long,
    val deleteCount: Long,
    val skewRatio: Double,
)

/** Minimum-scale thresholds preventing dev/toy tables from tripping false small-file alarms. */
data class HealthCalibrationConfig(
    val minFilesForSmallFilePenalty: Long = 20L,
    val fullPenaltyFiles: Long = 50L,
    val minBytesForFullPenalty: Long = 256L * MB,
    val minTotalFilesForSkew: Long = 20L,
    val minPartitionFilesForSkew: Long = 10L,
)

/** Configurable unit rates for FinOps storage/scan overhead estimation. */
data class CostEstimateConfig(
    val s3GetPer1000Usd: Double = 0.0004,
    val scanPerTbUsd: Double = 5.0,
    val queriesPerDay: Int = 100,
    val targetOptimalFileBytes: Long = 256L * MB,
)

/** Estimated monthly FinOps overhead caused by small files and delete-on-read overhead. */
data class CostEstimate(
    val monthlyExtraS3GetUsd: Double,
    val monthlyExtraScanUsd: Double,
    val assumptions: List<String>,
)

enum class FindingSeverity {
    CRITICAL,
    WARNING,
    INFO,
}

/** Single concrete diagnostic finding surfaced in the profiler. */
data class HealthFinding(
    val severity: FindingSeverity,
    val code: String,
    val title: String,
    val detail: String,
    val metricValue: String,
)

/** Full table health analysis computed without any running Spark/Trino cluster. */
data class HealthReport(
    val healthScore: Int,
    val formatAwareMode: TableHealthMode,
    val totalFiles: Long,
    val totalBytes: Long,
    val smallFileRatio: Double,
    val histogram: Map<SizeBucket, Long>,
    val partitionSkewTopN: List<PartitionSkewEntry>,
    val deleteOverhead: DeleteOverheadSummary,
    val snapshotBloatCount: Int,
    val costEstimate: CostEstimate,
    val topFinding: HealthFinding?,
    val findings: List<HealthFinding>,
    val isBelowMinimumScale: Boolean = false,
    val scaleNote: String? = null,
    /** Number of non-empty partitions in the table; -1 when unknown. Lets callers tell if [partitionSkewTopN] was truncated. */
    val partitionCount: Int = -1,
    /** Partitions holding small files or delete artifacts, most affected first (capped); independent of the top-N display list. */
    val partitionsNeedingWork: List<PartitionSkewEntry> = emptyList(),
)

/** Diff between two snapshots or Delta table versions. */
data class SnapshotDiff(
    val fromSnapshotId: Long,
    val toSnapshotId: Long,
    val schemaDiffs: List<SchemaFieldDiff>,
    val filesAdded: Long,
    val filesRemoved: Long,
    val bytesDelta: Long,
    val recordsDelta: Long?,
    val deleteFilesDelta: Long,
    val isSummaryOnly: Boolean,
)

/** Individual data-file block drawn in exact mode on the Time-Scrub Heatmap. */
data class HeatmapItem(
    val fileIndex: Int,
    val partitionDisplay: String,
    val sizeBytes: Long,
    val sizeBucket: SizeBucket,
    val deleteOverlayCount: Int,
    val path: String,
)

/** Aggregated cell drawn in density mode when a snapshot exceeds the exact-block threshold. */
data class HeatmapDensityCell(
    val partitionDisplay: String,
    val sizeBucket: SizeBucket,
    val fileCount: Long,
    val totalBytes: Long,
    val deleteCount: Long,
)

/** Visual layout frame for one point on the Time-Scrub Heatmap slider. */
data class HeatmapFrame(
    val snapshotId: Long,
    val isDensityMode: Boolean,
    val items: List<HeatmapItem>,
    val densityCells: List<HeatmapDensityCell>,
    val totalFiles: Long,
    val totalBytes: Long,
)

/** Offline predicate-pruning simulation outcome and clustering advice. */
data class PruningResult(
    val predicateRaw: String,
    val totalFiles: Long,
    val scannedFiles: Long,
    val skippedFiles: Long,
    val totalBytes: Long,
    val scannedBytes: Long,
    val scannedMask: BitSet,
    val insights: List<String>,
    val isEstimate: Boolean,
)
