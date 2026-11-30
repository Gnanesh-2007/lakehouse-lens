package com.lakehouselens.diagnostics

import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.SchemaChangeType
import com.lakehouselens.model.SchemaField
import com.lakehouselens.model.SchemaFieldDiff
import com.lakehouselens.model.SchemaVersion
import com.lakehouselens.model.SnapshotDiff
import com.lakehouselens.model.SnapshotNode
import com.lakehouselens.model.TableSnapshotState

/**
 * Computes schema-evolution diffs (field-ID and physical-name aware) and file/byte/delete deltas
 * between two snapshots or Delta table versions.
 */
object SnapshotDiffEngine {

    fun diff(
        from: TableSnapshotState,
        to: TableSnapshotState,
        summaryOnly: Boolean = false,
    ): SnapshotDiff {
        val fromSnap = from.snapshots.firstOrNull { it.id == from.currentSnapshotId }
        val toSnap = to.snapshots.firstOrNull { it.id == to.currentSnapshotId }

        val schemaDiffs = if (summaryOnly) {
            emptyList()
        } else {
            diffSchemas(from.currentSchema(), to.currentSchema())
        }

        if (summaryOnly || from.files.sampled || to.files.sampled) {
            val fromFiles = fromSnap?.totalFiles ?: from.files.totalObservedDataFiles
            val toFiles = toSnap?.totalFiles ?: to.files.totalObservedDataFiles
            val fromBytes = fromSnap?.totalBytes ?: from.files.totalObservedDataBytes
            val toBytes = toSnap?.totalBytes ?: to.files.totalObservedDataBytes
            val deltaFiles = toFiles - fromFiles

            val fromRecs = fromSnap?.totalRecords ?: from.files.knownRecordsOrNull
            val toRecs = toSnap?.totalRecords ?: to.files.knownRecordsOrNull
            val recDelta = if (fromRecs != null && toRecs != null) toRecs - fromRecs else null

            val fromDel = from.deleteSummary.positionDeleteFiles +
                from.deleteSummary.equalityDeleteFiles +
                from.deleteSummary.deletionVectorCount
            val toDel = to.deleteSummary.positionDeleteFiles +
                to.deleteSummary.equalityDeleteFiles +
                to.deleteSummary.deletionVectorCount

            return SnapshotDiff(
                fromSnapshotId = from.currentSnapshotId,
                toSnapshotId = to.currentSnapshotId,
                schemaDiffs = schemaDiffs,
                filesAdded = deltaFiles.coerceAtLeast(0L),
                filesRemoved = (-deltaFiles).coerceAtLeast(0L),
                bytesDelta = toBytes - fromBytes,
                recordsDelta = recDelta,
                deleteFilesDelta = toDel - fromDel,
                isSummaryOnly = summaryOnly,
            )
        }

        val fromDataSet = collectFileMap(from)
        val toDataSet = collectFileMap(to)

        var filesAdded = 0L
        var filesRemoved = 0L
        for (key in toDataSet.keys) {
            if (!fromDataSet.containsKey(key)) filesAdded++
        }
        for (key in fromDataSet.keys) {
            if (!toDataSet.containsKey(key)) filesRemoved++
        }

        val fromDel = from.deleteSummary.positionDeleteFiles +
            from.deleteSummary.equalityDeleteFiles +
            from.deleteSummary.deletionVectorCount
        val toDel = to.deleteSummary.positionDeleteFiles +
            to.deleteSummary.equalityDeleteFiles +
            to.deleteSummary.deletionVectorCount

        val fromRecords = from.files.knownRecordsOrNull
        val toRecords = to.files.knownRecordsOrNull
        val recDelta = if (fromRecords != null && toRecords != null) toRecords - fromRecords else null

        return SnapshotDiff(
            fromSnapshotId = from.currentSnapshotId,
            toSnapshotId = to.currentSnapshotId,
            schemaDiffs = schemaDiffs,
            filesAdded = filesAdded,
            filesRemoved = filesRemoved,
            bytesDelta = to.files.totalObservedDataBytes - from.files.totalObservedDataBytes,
            recordsDelta = recDelta,
            deleteFilesDelta = toDel - fromDel,
            isSummaryOnly = false,
        )
    }

    /** Fast summary-only diff between two snapshots (used in Free tier teaser). */
    fun diffSummaryOnly(from: SnapshotNode, to: SnapshotNode): SnapshotDiff {
        val fromFiles = from.totalFiles ?: 0L
        val toFiles = to.totalFiles ?: 0L
        val deltaFiles = toFiles - fromFiles
        val bytesDelta = (to.totalBytes ?: 0L) - (from.totalBytes ?: 0L)
        val recDelta = if (from.totalRecords != null && to.totalRecords != null) {
            to.totalRecords!! - from.totalRecords!!
        } else {
            null
        }
        return SnapshotDiff(
            fromSnapshotId = from.id,
            toSnapshotId = to.id,
            schemaDiffs = emptyList(),
            filesAdded = deltaFiles.coerceAtLeast(0L),
            filesRemoved = (-deltaFiles).coerceAtLeast(0L),
            bytesDelta = bytesDelta,
            recordsDelta = recDelta,
            deleteFilesDelta = 0L,
            isSummaryOnly = true,
        )
    }

    fun diffSchemas(fromSchema: SchemaVersion?, toSchema: SchemaVersion?): List<SchemaFieldDiff> {
        if (fromSchema == null && toSchema == null) return emptyList()
        if (fromSchema == null) {
            return flattenAll(toSchema!!.fields, "").map { (path, field) ->
                SchemaFieldDiff(path, SchemaChangeType.ADDED, before = null, after = field.typeString, fieldId = field.id)
            }
        }
        if (toSchema == null) {
            return flattenAll(fromSchema.fields, "").map { (path, field) ->
                SchemaFieldDiff(path, SchemaChangeType.REMOVED, before = field.typeString, after = null, fieldId = field.id)
            }
        }

        val diffs = ArrayList<SchemaFieldDiff>()
        diffFieldList("", fromSchema.fields, toSchema.fields, diffs)
        return diffs
    }

    private fun diffFieldList(
        parentPath: String,
        beforeList: List<SchemaField>,
        afterList: List<SchemaField>,
        diffs: MutableList<SchemaFieldDiff>,
    ) {
        val afterById = afterList.mapNotNull { f -> f.id?.let { it to f } }.toMap()
        val afterByPhysical = afterList.mapNotNull { f -> f.physicalName?.let { it to f } }.toMap()
        val afterByName = afterList.associateBy { it.name }
        val matchedAfter = HashSet<SchemaField>()

        for (b in beforeList) {
            val match = (b.id?.let { afterById[it] })
                ?: (b.physicalName?.let { afterByPhysical[it] })
                ?: afterByName[b.name]

            val bPath = if (parentPath.isEmpty()) b.name else "$parentPath.${b.name}"
            if (match == null) {
                diffs += SchemaFieldDiff(
                    fieldPath = bPath,
                    changeType = SchemaChangeType.REMOVED,
                    before = b.typeString,
                    after = null,
                    fieldId = b.id,
                )
            } else {
                matchedAfter += match
                val targetPath = if (parentPath.isEmpty()) match.name else "$parentPath.${match.name}"
                if (b.name != match.name) {
                    diffs += SchemaFieldDiff(
                        fieldPath = targetPath,
                        changeType = SchemaChangeType.RENAMED,
                        before = b.name,
                        after = match.name,
                        fieldId = match.id,
                    )
                }
                if (b.typeString != match.typeString && b.children.isEmpty() && match.children.isEmpty()) {
                    diffs += SchemaFieldDiff(
                        fieldPath = targetPath,
                        changeType = SchemaChangeType.TYPE_CHANGED,
                        before = b.typeString,
                        after = match.typeString,
                        fieldId = match.id,
                    )
                }
                if (b.nullable != match.nullable) {
                    diffs += SchemaFieldDiff(
                        fieldPath = targetPath,
                        changeType = SchemaChangeType.NULLABILITY_CHANGED,
                        before = if (b.nullable) "nullable" else "required",
                        after = if (match.nullable) "nullable" else "required",
                        fieldId = match.id,
                    )
                }
                if (b.children.isNotEmpty() || match.children.isNotEmpty()) {
                    diffFieldList(targetPath, b.children, match.children, diffs)
                }
            }
        }

        for (a in afterList) {
            if (!matchedAfter.contains(a)) {
                val aPath = if (parentPath.isEmpty()) a.name else "$parentPath.${a.name}"
                diffs += SchemaFieldDiff(
                    fieldPath = aPath,
                    changeType = SchemaChangeType.ADDED,
                    before = null,
                    after = a.typeString,
                    fieldId = a.id,
                )
            }
        }
    }

    private fun flattenAll(fields: List<SchemaField>, prefix: String): List<Pair<String, SchemaField>> {
        val out = ArrayList<Pair<String, SchemaField>>()
        for (f in fields) {
            val path = if (prefix.isEmpty()) f.name else "$prefix.${f.name}"
            out += path to f
            if (f.children.isNotEmpty()) {
                out += flattenAll(f.children, path)
            }
        }
        return out
    }

    private fun collectFileMap(state: TableSnapshotState): Map<String, Long> {
        val map = HashMap<String, Long>()
        val store = state.files
        for (i in 0 until store.storedCount) {
            if (store.contentTypeAt(i) == FileContentType.DATA) {
                map[store.pathAt(i)] = store.sizes[i]
            }
        }
        return map
    }
}
