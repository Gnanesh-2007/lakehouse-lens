package com.lakehouselens.model

/** Represents a single column or nested field in a table schema version. */
data class SchemaField(
    val id: Int?,
    val name: String,
    val physicalName: String?,
    val typeString: String,
    val nullable: Boolean,
    val doc: String? = null,
    val children: List<SchemaField> = emptyList(),
)

/** Snapshot-scoped schema definition preserving schema evolution history. */
data class SchemaVersion(
    val schemaId: Int,
    val fields: List<SchemaField>,
)

/** Classification of a single field change between two schema versions. */
enum class SchemaChangeType {
    ADDED,
    REMOVED,
    TYPE_CHANGED,
    NULLABILITY_CHANGED,
    RENAMED,
}

/** Field-level difference computed between two schema versions. */
data class SchemaFieldDiff(
    val fieldPath: String,
    val changeType: SchemaChangeType,
    val before: String? = null,
    val after: String? = null,
    val fieldId: Int? = null,
)
