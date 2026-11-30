package com.lakehouselens.model

/** Kind of named Iceberg snapshot reference. */
enum class RefType {
    BRANCH,
    TAG,
}

/** Named reference (branch or tag) pointing to a snapshot ID. */
data class TableRef(
    val name: String,
    val type: RefType,
    val snapshotId: Long,
)

/** Single commit/snapshot node in table history lineage. */
data class SnapshotNode(
    val id: Long,
    val parentId: Long?,
    val timestampMs: Long,
    val operation: String,
    val schemaId: Int?,
    val summary: Map<String, String> = emptyMap(),
    val manifestListPath: String? = null,
    val totalFiles: Long? = null,
    val totalBytes: Long? = null,
    val totalRecords: Long? = null,
    val addedFiles: Long? = null,
    val deletedFiles: Long? = null,
    val refs: List<TableRef> = emptyList(),
)
