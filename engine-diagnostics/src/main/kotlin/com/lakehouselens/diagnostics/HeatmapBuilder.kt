package com.lakehouselens.diagnostics

import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.HeatmapDensityCell
import com.lakehouselens.model.HeatmapFrame
import com.lakehouselens.model.HeatmapItem
import com.lakehouselens.model.SizeBucket
import com.lakehouselens.model.TableSnapshotState

/**
 * Produces a 60fps-ready visual frame for the Time-Scrub File-Layout Heatmap.
 *
 * Renders exact individual file rectangles up to [maxExactFiles] (default 5,000), and
 * automatically switches to an exact `partition x sizeBucket` density grid beyond that limit.
 */
object HeatmapBuilder {

    const val DEFAULT_EXACT_THRESHOLD: Int = 5_000

    fun build(
        state: TableSnapshotState,
        maxExactFiles: Int = DEFAULT_EXACT_THRESHOLD,
    ): HeatmapFrame {
        val store = state.files
        val totalDataFiles = store.totalObservedDataFiles
        val totalDataBytes = store.totalObservedDataBytes

        val useDensityMode = store.sampled || totalDataFiles > maxExactFiles.toLong()
        if (!useDensityMode) {
            val items = ArrayList<HeatmapItem>(totalDataFiles.toInt().coerceAtLeast(0))
            for (i in 0 until store.storedCount) {
                if (store.contentTypeAt(i) != FileContentType.DATA) continue
                val size = store.sizes[i]
                val partDisplay = store.partitionAt(i).displayValue.ifEmpty { "<unpartitioned>" }
                items += HeatmapItem(
                    fileIndex = i,
                    partitionDisplay = partDisplay,
                    sizeBytes = size,
                    sizeBucket = SizeBucket.fromBytes(size),
                    deleteOverlayCount = store.deleteFileCounts[i],
                    path = store.pathAt(i),
                )
            }
            return HeatmapFrame(
                snapshotId = state.currentSnapshotId,
                isDensityMode = false,
                items = items,
                densityCells = emptyList(),
                totalFiles = totalDataFiles,
                totalBytes = totalDataBytes,
            )
        }

        val cells = ArrayList<HeatmapDensityCell>()
        val sortedPartitions = store.streamingAggregates.partitionStats
            .filter { it.dataFileCount > 0L }
            .sortedByDescending { it.dataFileCount }

        for (p in sortedPartitions) {
            val partLabel = p.partition.displayValue.ifEmpty { "<unpartitioned>" }
            for (bucket in SizeBucket.entries) {
                val count = p.bucketCounts[bucket.ordinal]
                if (count > 0L) {
                    cells += HeatmapDensityCell(
                        partitionDisplay = partLabel,
                        sizeBucket = bucket,
                        fileCount = count,
                        totalBytes = p.bucketBytes[bucket.ordinal],
                        deleteCount = p.deleteOverlayCount,
                    )
                }
            }
        }

        return HeatmapFrame(
            snapshotId = state.currentSnapshotId,
            isDensityMode = true,
            items = emptyList(),
            densityCells = cells,
            totalFiles = totalDataFiles,
            totalBytes = totalDataBytes,
        )
    }
}
