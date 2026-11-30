package com.lakehouselens.diagnostics

import com.lakehouselens.delta.DeltaInspector
import com.lakehouselens.delta.DeltaPruningSimulator
import com.lakehouselens.delta.DeltaReplayContext
import com.lakehouselens.iceberg.IcebergInspectContext
import com.lakehouselens.iceberg.IcebergInspector
import com.lakehouselens.iceberg.IcebergPruningSimulator
import com.lakehouselens.model.CostEstimateConfig
import com.lakehouselens.model.FileColumnarStore
import com.lakehouselens.model.HealthReport
import com.lakehouselens.model.HeatmapFrame
import com.lakehouselens.model.PruningResult
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableSnapshotState
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.StorageDetector
import com.lakehouselens.storage.TableStorage

data class LakehouseInspectionBundle(
    val state: TableSnapshotState,
    val healthReport: HealthReport,
    val heatmapFrame: HeatmapFrame,
    val icebergContext: IcebergInspectContext? = null,
    val deltaContext: DeltaReplayContext? = null,
)

/**
 * Top-level unified entry point combining format detection, Iceberg/Delta inspection,
 * layout health analysis, heatmap construction, and offline pruning simulation.
 */
class LakehouseInspector(
    private val deltaInspector: DeltaInspector = DeltaInspector(),
) {

    fun inspect(
        storage: TableStorage,
        preferredFormat: TableFormat? = null,
        explicitIcebergMetadataPath: String? = null,
        targetSnapshotOrVersion: Long? = null,
        includeDeltaStatsForPruning: Boolean = false,
        costConfig: CostEstimateConfig = CostEstimateConfig(),
        maxExactFiles: Int = FileColumnarStore.DEFAULT_MAX_EXACT_FILES,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): LakehouseInspectionBundle {
        cancellation.throwIfCancelled()

        val detected = StorageDetector.detect(storage, cancellation)
        if (detected.isEmpty) {
            throw IllegalStateException("Neither Apache Iceberg (metadata/) nor Delta Lake (_delta_log/) markers were found at ${storage.rootUri}")
        }

        val chosenFormat: TableFormat = when {
            preferredFormat == TableFormat.ICEBERG && detected.hasIceberg -> TableFormat.ICEBERG
            preferredFormat == TableFormat.DELTA && detected.hasDelta -> TableFormat.DELTA
            detected.hasIceberg && !detected.hasDelta -> TableFormat.ICEBERG
            detected.hasDelta && !detected.hasIceberg -> TableFormat.DELTA
            else -> preferredFormat ?: TableFormat.ICEBERG // UniForm default with explicit warning
        }

        val extraWarnings = if (detected.isUniForm) {
            listOf("UniForm table detected (both _delta_log/ and metadata/ present); inspecting $chosenFormat view.")
        } else {
            emptyList()
        }

        return when (chosenFormat) {
            TableFormat.ICEBERG -> {
                val ctx = IcebergInspector.inspectWithContext(
                    storage = storage,
                    explicitMetadataPath = explicitIcebergMetadataPath,
                    requestedSnapshotId = targetSnapshotOrVersion,
                    maxExactFiles = maxExactFiles,
                    cancellation = cancellation,
                )
                val mergedState = if (extraWarnings.isEmpty()) {
                    ctx.snapshotState
                } else {
                    ctx.snapshotState.copy(warnings = extraWarnings + ctx.snapshotState.warnings)
                }
                val updatedCtx = ctx.copy(snapshotState = mergedState)
                LakehouseInspectionBundle(
                    state = mergedState,
                    healthReport = TableHealthAnalyzer.analyze(mergedState, costConfig),
                    heatmapFrame = HeatmapBuilder.build(mergedState),
                    icebergContext = updatedCtx,
                )
            }
            TableFormat.DELTA -> {
                val ctx = deltaInspector.inspectWithContext(
                    storage = storage,
                    requestedVersion = targetSnapshotOrVersion,
                    includeStats = includeDeltaStatsForPruning,
                    maxExactFiles = maxExactFiles,
                    cancellation = cancellation,
                )
                val mergedState = if (extraWarnings.isEmpty()) {
                    ctx.snapshotState
                } else {
                    ctx.snapshotState.copy(warnings = extraWarnings + ctx.snapshotState.warnings)
                }
                val updatedCtx = ctx.copy(snapshotState = mergedState)
                LakehouseInspectionBundle(
                    state = mergedState,
                    healthReport = TableHealthAnalyzer.analyze(mergedState, costConfig),
                    heatmapFrame = HeatmapBuilder.build(mergedState),
                    deltaContext = updatedCtx,
                )
            }
        }
    }

    fun simulatePruning(
        bundle: LakehouseInspectionBundle,
        whereSql: String,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): PruningResult {
        bundle.icebergContext?.let {
            return IcebergPruningSimulator.simulate(it, whereSql, cancellation)
        }
        bundle.deltaContext?.let {
            return DeltaPruningSimulator.simulate(it, whereSql)
        }
        throw IllegalStateException("Inspection bundle does not contain an active Iceberg or Delta context.")
    }
}
