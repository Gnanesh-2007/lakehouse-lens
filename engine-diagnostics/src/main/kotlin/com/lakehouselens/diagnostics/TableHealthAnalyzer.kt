package com.lakehouselens.diagnostics

import com.lakehouselens.model.CostEstimate
import com.lakehouselens.model.CostEstimateConfig
import com.lakehouselens.model.DeleteOverheadSummary
import com.lakehouselens.model.FindingSeverity
import com.lakehouselens.model.HealthCalibrationConfig
import com.lakehouselens.model.HealthFinding
import com.lakehouselens.model.HealthReport
import com.lakehouselens.model.PartitionSkewEntry
import com.lakehouselens.model.SizeBucket
import com.lakehouselens.model.TableHealthMode
import com.lakehouselens.model.TableSnapshotState
import kotlin.math.ceil
import kotlin.math.max
import kotlin.math.roundToInt

/**
 * Computes format-aware layout health scores, size histograms, partition skew,
 * delete-file overhead, snapshot bloat, and FinOps cost estimates without a cluster.
 */
object TableHealthAnalyzer {

    const val SNAPSHOT_BLOAT_THRESHOLD: Int = 100

    /** Cap on [HealthReport.partitionsNeedingWork]; a list this long is treated as possibly incomplete. */
    const val MAX_WORK_PARTITIONS: Int = 20

    /** Default number of partitions kept in [HealthReport.partitionSkewTopN]. */
    const val DEFAULT_TOP_SKEW_LIMIT: Int = 10

    /**
     * Small-file findings are only CRITICAL when files under 16 MB hold at least this share of the
     * table's bytes. A high file-count share that holds almost no data is reported as a warning.
     */
    const val CRITICAL_MIN_SMALL_BYTES_SHARE: Double = 0.05

    private fun formatBytes(bytes: Long): String = when {
        bytes >= 1L shl 30 -> String.format("%.2f GB", bytes / (1024.0 * 1024.0 * 1024.0))
        bytes >= 1L shl 20 -> String.format("%.1f MB", bytes / (1024.0 * 1024.0))
        bytes >= 1L shl 10 -> String.format("%.0f KB", bytes / 1024.0)
        else -> "$bytes B"
    }

    fun analyze(
        state: TableSnapshotState,
        costConfig: CostEstimateConfig = CostEstimateConfig(),
        topSkewLimit: Int = DEFAULT_TOP_SKEW_LIMIT,
        calibration: HealthCalibrationConfig = HealthCalibrationConfig(),
    ): HealthReport {
        val files = state.files
        val agg = files.streamingAggregates

        val histogram = linkedMapOf<SizeBucket, Long>()
        SizeBucket.entries.forEach { bucket ->
            histogram[bucket] = agg.bucketCounts[bucket.ordinal]
        }

        val totalDataFiles = files.totalObservedDataFiles
        val totalDataBytes = files.totalObservedDataBytes
        val tinyFiles = agg.bucketCounts[SizeBucket.TINY_LT_1MB.ordinal]
        val smallFiles = agg.bucketCounts[SizeBucket.SMALL_1_TO_16MB.ordinal]
        val totalSmallFiles = tinyFiles + smallFiles
        val smallFileRatio = if (totalDataFiles > 0L) totalSmallFiles.toDouble() / totalDataFiles else 0.0

        val isBelowMinimumScale = totalDataFiles < calibration.minFilesForSmallFilePenalty
        val scaleNote = if (isBelowMinimumScale) {
            "Dev / sample scale ($totalDataFiles data file(s), below ${calibration.minFilesForSmallFilePenalty}-file minimum); small-file and skew alarms are suppressed."
        } else {
            null
        }

        val isPartitionAware = state.healthMode == TableHealthMode.PARTITIONED
        val nonEmptyPartitions = agg.partitionStats.filter { it.dataFileCount > 0L }
        val avgFilesPerPartition = if (nonEmptyPartitions.isNotEmpty()) {
            totalDataFiles.toDouble() / nonEmptyPartitions.size
        } else {
            1.0
        }

        // The per-partition breakdown is listed for every layout with several partitions (Z-ordered tables
        // are usually partitioned too); only the skew penalty and finding are gated on [isPartitionAware].
        val allPartitionEntries = if (nonEmptyPartitions.size > 1) {
            nonEmptyPartitions.map { p ->
                PartitionSkewEntry(
                    specId = p.partition.specId,
                    partitionDisplay = p.partition.displayValue.ifEmpty { "<unpartitioned>" },
                    fileCount = p.dataFileCount,
                    totalBytes = p.dataBytes,
                    smallFileCount = p.smallDataFileCount,
                    deleteCount = p.deleteOverlayCount,
                    skewRatio = p.dataFileCount / max(1.0, avgFilesPerPartition),
                )
            }
        } else {
            emptyList()
        }
        val partitionSkewTopN = allPartitionEntries
            .sortedWith(compareByDescending<PartitionSkewEntry> { it.fileCount }.thenByDescending { it.smallFileCount })
            .take(topSkewLimit)
        // Partitions that actually hold small files or delete artifacts, independent of the top-N display cap,
        // so generated maintenance SQL can be scoped faithfully even on tables with many partitions.
        val partitionsNeedingWork = allPartitionEntries
            .filter { it.smallFileCount > 0L || it.deleteCount > 0L }
            .sortedByDescending { it.smallFileCount + it.deleteCount }
            .take(MAX_WORK_PARTITIONS)

        val topSkewed = partitionSkewTopN.firstOrNull()
        val maxSkewRatio = topSkewed?.skewRatio ?: 1.0
        val snapshotBloatCount = state.snapshots.size
        val deleteSummary = state.deleteSummary

        // For partitioned tables with >1 partition, only partitions holding >1 file can actually be compacted
        var compactableTinyFiles = tinyFiles
        var compactableSmallFiles = smallFiles
        var compactableSmallBytes = agg.bucketBytes[SizeBucket.TINY_LT_1MB.ordinal] +
            agg.bucketBytes[SizeBucket.SMALL_1_TO_16MB.ordinal]
        if (isPartitionAware && nonEmptyPartitions.size > 1) {
            compactableTinyFiles = 0L
            compactableSmallFiles = 0L
            compactableSmallBytes = 0L
            for (p in nonEmptyPartitions) {
                if (p.dataFileCount > 1L) {
                    compactableTinyFiles += p.bucketCounts[SizeBucket.TINY_LT_1MB.ordinal]
                    compactableSmallFiles += p.bucketCounts[SizeBucket.SMALL_1_TO_16MB.ordinal]
                    compactableSmallBytes += p.bucketBytes[SizeBucket.TINY_LT_1MB.ordinal] +
                        p.bucketBytes[SizeBucket.SMALL_1_TO_16MB.ordinal]
                }
            }
        }

        val smallFileScaleFactor = when {
            isBelowMinimumScale -> 0.0
            totalDataFiles >= calibration.fullPenaltyFiles || totalDataBytes >= calibration.minBytesForFullPenalty -> 1.0
            else -> {
                val span = max(1L, calibration.fullPenaltyFiles - calibration.minFilesForSmallFilePenalty).toDouble()
                0.25 + 0.75 * ((totalDataFiles - calibration.minFilesForSmallFilePenalty).toDouble() / span)
            }
        }

        // Weighted health scoring (100 = pristine)
        var score = 100.0

        // 1. Small-file penalty (up to 45 pts, scaled by minimum-scale rules)
        if (!isBelowMinimumScale && totalDataFiles > 1L) {
            val tinyRatio = compactableTinyFiles.toDouble() / totalDataFiles
            val smallOnlyRatio = compactableSmallFiles.toDouble() / totalDataFiles
            val effectiveSmallPenalty = (tinyRatio * 45.0) + (smallOnlyRatio * 28.0)
            score -= effectiveSmallPenalty.coerceAtMost(45.0) * smallFileScaleFactor
        }

        // 2. Delete-file / DV overhead penalty (up to 25 pts)
        val totalDeleteArtifacts = deleteSummary.positionDeleteFiles +
            deleteSummary.equalityDeleteFiles +
            deleteSummary.deletionVectorCount
        val deleteArtifactRatio = if (totalDataFiles > 0L) {
            totalDeleteArtifacts.toDouble() / totalDataFiles
        } else {
            0.0
        }
        // Only meaningful when the table's row total is exact; a partial sum would inflate the ratio.
        val deletedRowRatio = if (files.recordsComplete &&
            (deleteSummary.exactDeletedRows ?: 0L) > 0L &&
            files.totalObservedRecords > 0L
        ) {
            deleteSummary.exactDeletedRows!!.toDouble() / files.totalObservedRecords
        } else {
            0.0
        }
        val eqPenaltyBoost = if (deleteSummary.equalityDeleteFiles > 0L) 8.0 else 0.0
        val deletePenalty = ((deleteArtifactRatio * 22.0) + (deletedRowRatio * 25.0) + eqPenaltyBoost).coerceAtMost(25.0)
        score -= deletePenalty

        // 3. Partition skew penalty (up to 15 pts; skipped for Liquid Clustered / Z-Ordered / Unpartitioned / dev-scale)
        val hasMaterialSkew = isPartitionAware &&
            nonEmptyPartitions.size > 1 &&
            totalDataFiles >= calibration.minTotalFilesForSkew &&
            (topSkewed?.fileCount ?: 0L) >= calibration.minPartitionFilesForSkew
        if (hasMaterialSkew && maxSkewRatio > 4.0) {
            val skewPenalty = ((maxSkewRatio - 4.0) * 1.5).coerceAtMost(15.0)
            score -= skewPenalty
        }

        // 4. Snapshot bloat penalty (up to 15 pts; matches SNAPSHOT_BLOAT finding threshold)
        if (snapshotBloatCount > SNAPSHOT_BLOAT_THRESHOLD) {
            val snapPenalty = ((snapshotBloatCount - SNAPSHOT_BLOAT_THRESHOLD) / 15.0).coerceAtMost(15.0)
            score -= snapPenalty
        }

        val finalScore = score.roundToInt().coerceIn(0, 100)

        // FinOps Cost Overhead Estimate
        val costEstimate = estimateCostOverhead(
            totalDataFiles = totalDataFiles,
            totalDataBytes = totalDataBytes,
            deleteArtifactCount = totalDeleteArtifacts,
            deletedRowRatio = deletedRowRatio,
            isBelowMinimumScale = isBelowMinimumScale,
            scaleNote = scaleNote,
            config = costConfig,
        )

        // Findings
        val compactableTinyRatio = if (totalDataFiles > 0L) compactableTinyFiles.toDouble() / totalDataFiles else 0.0
        val compactableSmallRatio = if (totalDataFiles > 0L) (compactableTinyFiles + compactableSmallFiles).toDouble() / totalDataFiles else 0.0
        val findings = buildFindings(
            totalDataFiles = totalDataFiles,
            compactableTinyFiles = compactableTinyFiles,
            compactableSmallFiles = compactableSmallFiles,
            compactableSmallBytes = compactableSmallBytes,
            totalDataBytes = totalDataBytes,
            compactableTinyRatio = compactableTinyRatio,
            compactableSmallRatio = compactableSmallRatio,
            isBelowMinimumScale = isBelowMinimumScale,
            scaleNote = scaleNote,
            healthMode = state.healthMode,
            hasMaterialSkew = hasMaterialSkew,
            maxSkewRatio = maxSkewRatio,
            topSkewed = topSkewed,
            deleteSummary = deleteSummary,
            snapshotBloatCount = snapshotBloatCount,
            sampled = files.sampled,
        )

        return HealthReport(
            healthScore = finalScore,
            formatAwareMode = state.healthMode,
            totalFiles = totalDataFiles,
            totalBytes = totalDataBytes,
            smallFileRatio = smallFileRatio,
            histogram = histogram,
            partitionSkewTopN = partitionSkewTopN,
            deleteOverhead = deleteSummary,
            snapshotBloatCount = snapshotBloatCount,
            costEstimate = costEstimate,
            topFinding = findings.firstOrNull(),
            findings = findings,
            isBelowMinimumScale = isBelowMinimumScale,
            scaleNote = scaleNote,
            partitionCount = nonEmptyPartitions.size,
            partitionsNeedingWork = partitionsNeedingWork,
        )
    }

    private fun estimateCostOverhead(
        totalDataFiles: Long,
        totalDataBytes: Long,
        deleteArtifactCount: Long,
        deletedRowRatio: Double,
        isBelowMinimumScale: Boolean,
        scaleNote: String?,
        config: CostEstimateConfig,
    ): CostEstimate {
        if ((isBelowMinimumScale || totalDataFiles <= 1L) && deleteArtifactCount == 0L) {
            return CostEstimate(
                monthlyExtraS3GetUsd = 0.0,
                monthlyExtraScanUsd = 0.0,
                assumptions = listOf(scaleNote ?: "Table has minimal file overhead (<= 1 data file, 0 delete artifacts)."),
            )
        }
        val optimalFiles = if (totalDataBytes <= 0L) {
            1L
        } else {
            max(1L, ceil(totalDataBytes.toDouble() / config.targetOptimalFileBytes).toLong())
        }
        val extraDataFiles = max(0L, totalDataFiles - optimalFiles)
        val extraObjectGetsPerQuery = extraDataFiles + deleteArtifactCount
        val monthlyQueries = config.queriesPerDay.toLong().coerceAtLeast(1L) * 30L

        // Lower-bound assumption: at least 1 GET per extra small file / delete file (Parquet typically needs 2+ ranged GETs)
        val monthlyExtraGets = extraObjectGetsPerQuery.toDouble() * monthlyQueries
        val monthlyExtraS3GetUsd = (monthlyExtraGets / 1000.0) * config.s3GetPer1000Usd

        // Assume ~64 KB Parquet footer/column-metadata read overhead per extra tiny file + dead bytes from deletes
        val footerWasteBytes = extraDataFiles.toDouble() * (64.0 * 1024.0)
        val deadRowWasteBytes = totalDataBytes.toDouble() * deletedRowRatio.coerceIn(0.0, 0.9)
        val monthlyExtraScanTb = ((footerWasteBytes + deadRowWasteBytes) * monthlyQueries) / 1_000_000_000_000.0
        val monthlyExtraScanUsd = monthlyExtraScanTb * config.scanPerTbUsd

        val assumptions = listOf(
            "Assumes ${config.queriesPerDay} broad table scans/day (${monthlyQueries}/mo) reading uncompacted layout.",
            "Target compacted file size: ${config.targetOptimalFileBytes / (1024 * 1024)} MB (optimal files: $optimalFiles vs actual: $totalDataFiles).",
            "Lower-bound S3 GET estimate assumes at least 1 GET per extra file (Parquet reads typically issue 2+ ranged GETs for footer and column chunks); unit rate: \$${config.s3GetPer1000Usd} per 1,000 GETs, Scan: \$${config.scanPerTbUsd}/TB.",
            "Estimate assumes ~64 KB Parquet footer I/O per extra file plus deleted-row read amplification.",
        )

        return CostEstimate(
            monthlyExtraS3GetUsd = monthlyExtraS3GetUsd,
            monthlyExtraScanUsd = monthlyExtraScanUsd,
            assumptions = assumptions,
        )
    }

    private fun buildFindings(
        totalDataFiles: Long,
        compactableTinyFiles: Long,
        compactableSmallFiles: Long,
        compactableSmallBytes: Long,
        totalDataBytes: Long,
        compactableTinyRatio: Double,
        compactableSmallRatio: Double,
        isBelowMinimumScale: Boolean,
        scaleNote: String?,
        healthMode: TableHealthMode,
        hasMaterialSkew: Boolean,
        maxSkewRatio: Double,
        topSkewed: PartitionSkewEntry?,
        deleteSummary: DeleteOverheadSummary,
        snapshotBloatCount: Int,
        sampled: Boolean,
    ): List<HealthFinding> {
        val findings = ArrayList<HealthFinding>()
        val pctCompactableSmall = (compactableSmallRatio * 100.0).roundToInt()
        val smallBytesShare = if (totalDataBytes > 0L) compactableSmallBytes.toDouble() / totalDataBytes else 0.0
        val hasMaterialSmallFileBytes = smallBytesShare >= CRITICAL_MIN_SMALL_BYTES_SHARE

        if (isBelowMinimumScale) {
            findings += HealthFinding(
                severity = FindingSeverity.INFO,
                code = "BELOW_MINIMUM_SCALE",
                title = "Small / dev-scale table ($totalDataFiles file(s))",
                detail = scaleNote ?: "Below minimum file threshold for small-file compaction alarms.",
                metricValue = "$totalDataFiles files",
            )
        } else if ((compactableSmallRatio > 0.5 || compactableTinyRatio >= 0.35) && !hasMaterialSmallFileBytes) {
            // Many small files by count, but they hold almost none of the table's bytes: real, but low impact.
            findings += HealthFinding(
                severity = FindingSeverity.WARNING,
                code = "MODERATE_SMALL_FILES",
                title = "Small files, low impact (${compactableTinyFiles + compactableSmallFiles} files, ${formatBytes(compactableSmallBytes)})",
                detail = "Only ${String.format("%.2f", smallBytesShare * 100.0)}% of the table's bytes; compaction is not urgent.",
                metricValue = "$pctCompactableSmall%",
            )
        } else if (compactableSmallRatio > 0.5 || compactableTinyRatio >= 0.35) {
            findings += HealthFinding(
                severity = FindingSeverity.CRITICAL,
                code = "SMALL_FILE_BLOAT",
                title = "Severe small-file bloat ($pctCompactableSmall% of files under 16 MB)",
                detail = "$compactableTinyFiles files < 1 MB, $compactableSmallFiles files 1-16 MB, of $totalDataFiles. Compact soon.",
                metricValue = "$pctCompactableSmall%",
            )
        } else if (compactableSmallRatio >= 0.2) {
            findings += HealthFinding(
                severity = FindingSeverity.WARNING,
                code = "MODERATE_SMALL_FILES",
                title = "Moderate small-file fragmentation ($pctCompactableSmall% compactable under 16 MB)",
                detail = "${compactableTinyFiles + compactableSmallFiles} of $totalDataFiles data files are below 16 MB inside multi-file partitions.",
                metricValue = "$pctCompactableSmall%",
            )
        }

        if (deleteSummary.equalityDeleteFiles > 0L) {
            findings += HealthFinding(
                severity = FindingSeverity.CRITICAL,
                code = "EQUALITY_DELETE_STORM",
                title = "${deleteSummary.equalityDeleteFiles} equality delete file(s) active",
                detail = deleteSummary.note,
                metricValue = "${deleteSummary.equalityDeleteFiles} eq-del",
            )
        } else if (deleteSummary.positionDeleteFiles > 10L || deleteSummary.deletionVectorCount > 10L) {
            val totalDel = deleteSummary.positionDeleteFiles + deleteSummary.deletionVectorCount
            findings += HealthFinding(
                severity = FindingSeverity.WARNING,
                code = "DELETE_OVERHEAD",
                title = "$totalDel active delete file(s) / deletion vectors",
                detail = deleteSummary.note,
                metricValue = "$totalDel deletes",
            )
        }

        if (hasMaterialSkew && topSkewed != null && maxSkewRatio > 5.0) {
            findings += HealthFinding(
                severity = FindingSeverity.WARNING,
                code = "PARTITION_SKEW",
                title = "Hot partition skew (${String.format("%.1fx", maxSkewRatio)} average)",
                detail = "Partition '${topSkewed.partitionDisplay}' (spec ${topSkewed.specId}) holds ${topSkewed.fileCount} files (${topSkewed.smallFileCount} small).",
                metricValue = "${String.format("%.1fx", maxSkewRatio)}",
            )
        } else if (healthMode == TableHealthMode.LIQUID_CLUSTERED) {
            findings += HealthFinding(
                severity = FindingSeverity.INFO,
                code = "LIQUID_CLUSTERING_ACTIVE",
                title = "Liquid Clustering enabled",
                detail = "Partition skew checks are adapted for Liquid Clustering layout.",
                metricValue = "Liquid",
            )
        }

        if (snapshotBloatCount > SNAPSHOT_BLOAT_THRESHOLD) {
            findings += HealthFinding(
                severity = FindingSeverity.WARNING,
                code = "SNAPSHOT_BLOAT",
                title = "$snapshotBloatCount retained snapshots/commits",
                detail = "Long snapshot history increases metadata planning time and prevents old data cleanup.",
                metricValue = "$snapshotBloatCount snaps",
            )
        }

        if (sampled) {
            findings += HealthFinding(
                severity = FindingSeverity.INFO,
                code = "SAMPLED_FILE_STORE",
                title = "Large table running in bounded file-table mode",
                detail = "Exact file aggregates and histograms remain 100% accurate across all observed files; per-file list is capped to protect IDE heap.",
                metricValue = "Sampled",
            )
        }

        return findings.sortedBy { it.severity.ordinal }
    }
}
