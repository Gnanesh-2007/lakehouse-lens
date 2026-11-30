package com.lakehouselens.model

/** Complete inspected state of a lakehouse table at a target snapshot or Delta version. */
data class TableSnapshotState(
    val tableId: String,
    val format: TableFormat,
    val rootLocation: String,
    val resolvedMetadataPath: String,
    val resolutionMethod: ResolutionMethod,
    val healthMode: TableHealthMode,
    val currentSnapshotId: Long,
    val snapshots: List<SnapshotNode>,
    val refs: List<TableRef>,
    val schemas: List<SchemaVersion>,
    val files: FileColumnarStore,
    val deleteSummary: DeleteOverheadSummary,
    val warnings: List<String> = emptyList(),
) {
    /** True when active pointer was resolved via listing/hint heuristic without a live catalog. */
    val isHeuristicResolution: Boolean
        get() = resolutionMethod == ResolutionMethod.VERSION_HINT ||
            resolutionMethod == ResolutionMethod.HIGHEST_METADATA_LISTING

    fun currentSchema(): SchemaVersion? {
        val activeSnapshot = snapshots.firstOrNull { it.id == currentSnapshotId }
        val targetSchemaId = activeSnapshot?.schemaId
        return if (targetSchemaId != null) {
            schemas.firstOrNull { it.schemaId == targetSchemaId } ?: schemas.lastOrNull()
        } else {
            schemas.lastOrNull()
        }
    }
}
