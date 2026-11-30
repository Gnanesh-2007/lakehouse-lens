package com.lakehouselens.delta

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.lakehouselens.model.SchemaField

/**
 * Parses Delta Lake `metaData.schemaString` JSON and maps physical column names
 * (`delta.columnMapping.physicalName` in `name` / `id` column-mapping modes) back to
 * human-readable logical column names for partition skew displays and stats pruning.
 */
class DeltaColumnMapping(
    val mode: String,
    val fields: List<SchemaField>,
    val physicalToLogicalTopLevel: Map<String, String>,
    val logicalToPhysicalTopLevel: Map<String, String>,
    private val physicalPathToLogicalPath: Map<String, String>,
) {
    fun toLogicalTopLevel(physicalOrLogical: String): String =
        physicalToLogicalTopLevel[physicalOrLogical] ?: physicalOrLogical

    fun toPhysicalTopLevel(logical: String): String =
        logicalToPhysicalTopLevel[logical] ?: logical

    fun toLogicalPath(physicalPath: String): String =
        physicalPathToLogicalPath[physicalPath] ?: physicalPath

    companion object {
        private val mapper = ObjectMapper()

        fun parse(schemaString: String?, tableProperties: Map<String, String>): DeltaColumnMapping {
            val mode = tableProperties["delta.columnMapping.mode"]?.lowercase() ?: "none"
            if (schemaString.isNullOrBlank()) {
                return DeltaColumnMapping(
                    mode = mode,
                    fields = emptyList(),
                    physicalToLogicalTopLevel = emptyMap(),
                    logicalToPhysicalTopLevel = emptyMap(),
                    physicalPathToLogicalPath = emptyMap(),
                )
            }

            val root = mapper.readTree(schemaString)
            val physToLogTop = LinkedHashMap<String, String>()
            val logToPhysTop = LinkedHashMap<String, String>()
            val physPathToLogPath = LinkedHashMap<String, String>()

            val parsedFields = parseStructFields(
                fieldsNode = root.path("fields"),
                logicalParent = "",
                physicalParent = "",
                physPathToLogPath = physPathToLogPath,
                isTopLevel = true,
                physToLogTop = physToLogTop,
                logToPhysTop = logToPhysTop,
            )

            return DeltaColumnMapping(
                mode = mode,
                fields = parsedFields,
                physicalToLogicalTopLevel = physToLogTop,
                logicalToPhysicalTopLevel = logToPhysTop,
                physicalPathToLogicalPath = physPathToLogPath,
            )
        }

        private fun parseStructFields(
            fieldsNode: JsonNode,
            logicalParent: String,
            physicalParent: String,
            physPathToLogPath: MutableMap<String, String>,
            isTopLevel: Boolean,
            physToLogTop: MutableMap<String, String>,
            logToPhysTop: MutableMap<String, String>,
        ): List<SchemaField> {
            if (!fieldsNode.isArray) return emptyList()
            val out = ArrayList<SchemaField>(fieldsNode.size())
            for (fieldNode in fieldsNode) {
                val logicalName = fieldNode.path("name").asText("")
                if (logicalName.isEmpty()) continue
                val nullable = fieldNode.path("nullable").asBoolean(true)
                val meta = fieldNode.path("metadata")
                val id = if (meta.has("delta.columnMapping.id") && meta.get("delta.columnMapping.id").isNumber) {
                    meta.get("delta.columnMapping.id").asInt()
                } else {
                    null
                }
                val physicalName = meta.path("delta.columnMapping.physicalName")
                    .asText("")
                    .ifBlank { logicalName }
                val doc = meta.path("comment").asText("").ifBlank { null }

                val logicalPath = if (logicalParent.isEmpty()) logicalName else "$logicalParent.$logicalName"
                val physicalPath = if (physicalParent.isEmpty()) physicalName else "$physicalParent.$physicalName"
                physPathToLogPath[physicalPath] = logicalPath
                physPathToLogPath[logicalPath] = logicalPath

                if (isTopLevel) {
                    physToLogTop[physicalName] = logicalName
                    physToLogTop[logicalName] = logicalName
                    logToPhysTop[logicalName] = physicalName
                }

                val typeNode = fieldNode.path("type")
                val (typeStr, children) = parseTypeNode(
                    typeNode = typeNode,
                    logicalParent = logicalPath,
                    physicalParent = physicalPath,
                    physPathToLogPath = physPathToLogPath,
                    physToLogTop = physToLogTop,
                    logToPhysTop = logToPhysTop,
                )

                out += SchemaField(
                    id = id,
                    name = logicalName,
                    physicalName = physicalName,
                    typeString = typeStr,
                    nullable = nullable,
                    doc = doc,
                    children = children,
                )
            }
            return out
        }

        private fun parseTypeNode(
            typeNode: JsonNode,
            logicalParent: String,
            physicalParent: String,
            physPathToLogPath: MutableMap<String, String>,
            physToLogTop: MutableMap<String, String>,
            logToPhysTop: MutableMap<String, String>,
        ): Pair<String, List<SchemaField>> {
            if (typeNode.isTextual) {
                return typeNode.asText() to emptyList()
            }
            if (typeNode.isObject) {
                val kind = typeNode.path("type").asText("")
                return when (kind) {
                    "struct" -> {
                        val children = parseStructFields(
                            fieldsNode = typeNode.path("fields"),
                            logicalParent = logicalParent,
                            physicalParent = physicalParent,
                            physPathToLogPath = physPathToLogPath,
                            isTopLevel = false,
                            physToLogTop = physToLogTop,
                            logToPhysTop = logToPhysTop,
                        )
                        "struct<${children.joinToString(", ") { "${it.name}:${it.typeString}" }}>" to children
                    }
                    "array" -> {
                        val (elemStr, _) = parseTypeNode(
                            typeNode.path("elementType"),
                            logicalParent,
                            physicalParent,
                            physPathToLogPath,
                            physToLogTop,
                            logToPhysTop,
                        )
                        "array<$elemStr>" to emptyList()
                    }
                    "map" -> {
                        val (kStr, _) = parseTypeNode(
                            typeNode.path("keyType"),
                            logicalParent,
                            physicalParent,
                            physPathToLogPath,
                            physToLogTop,
                            logToPhysTop,
                        )
                        val (vStr, _) = parseTypeNode(
                            typeNode.path("valueType"),
                            logicalParent,
                            physicalParent,
                            physPathToLogPath,
                            physToLogTop,
                            logToPhysTop,
                        )
                        "map<$kStr, $vStr>" to emptyList()
                    }
                    else -> {
                        // Unknown / future Delta types (e.g. variant, geometry) degrade cleanly to string
                        typeNode.toString() to emptyList()
                    }
                }
            }
            return typeNode.toString() to emptyList()
        }
    }
}
