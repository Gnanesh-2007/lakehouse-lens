package com.lakehouselens.delta

import com.lakehouselens.storage.CancellationSignal
import dev.hardwood.InputFile
import dev.hardwood.reader.ParquetFileReader
import dev.hardwood.row.FieldAccessor
import dev.hardwood.row.PqList
import dev.hardwood.row.PqMap
import dev.hardwood.row.PqStruct
import dev.hardwood.row.StructAccessor
import dev.hardwood.schema.ColumnProjection
import dev.hardwood.schema.FileSchema
import dev.hardwood.schema.SchemaNode
import java.nio.file.Path

/**
 * Abstraction over Parquet checkpoint decoding for Delta Lake V1, multipart, V2, and `_sidecars/`.
 */
interface DeltaParquetCheckpointReader {
    fun readCheckpointFile(
        localFile: Path,
        includeStats: Boolean = false,
        cancellation: CancellationSignal = CancellationSignal.None,
        onProtocol: (DeltaProtocol) -> Unit,
        onMetaData: (DeltaMetaData) -> Unit,
        onAdd: (DeltaAddFile) -> Unit,
        onRemove: (DeltaRemoveFile) -> Unit,
        onDomainMetadata: (DeltaDomainMetadata) -> Unit,
        onSidecar: (DeltaSidecarFile) -> Unit,
    )
}

/**
 * Zero-Hadoop Parquet checkpoint reader powered by `dev.hardwood:hardwood-core`.
 *
 * Inspects the file's Parquet schema before building a [ColumnProjection] so V2 sidecars
 * (which contain only `add`/`remove`) and V1/V2 checkpoints project cleanly while skipping
 * heavy `add.stats` JSON strings unless [includeStats] is requested.
 */
class HardwoodDeltaCheckpointReader : DeltaParquetCheckpointReader {

    override fun readCheckpointFile(
        localFile: Path,
        includeStats: Boolean,
        cancellation: CancellationSignal,
        onProtocol: (DeltaProtocol) -> Unit,
        onMetaData: (DeltaMetaData) -> Unit,
        onAdd: (DeltaAddFile) -> Unit,
        onRemove: (DeltaRemoveFile) -> Unit,
        onDomainMetadata: (DeltaDomainMetadata) -> Unit,
        onSidecar: (DeltaSidecarFile) -> Unit,
    ) {
        cancellation.throwIfCancelled()
        ParquetFileReader.open(InputFile.of(localFile)).use { reader ->
            val projectedColumns = buildProjectionPaths(reader.fileSchema, includeStats)
            if (projectedColumns.isEmpty()) return

            val projection = ColumnProjection.columns(*projectedColumns.toTypedArray())
            reader.buildRowReader()
                .projection(projection)
                .build()
                .use { rows ->
                    while (rows.hasNext()) {
                        cancellation.throwIfCancelled()
                        rows.next()

                        val fieldNames = collectFieldNames(rows)
                        if ("protocol" in fieldNames && !rows.isNull("protocol")) {
                            rows.getStruct("protocol")?.let { onProtocol(readProtocol(it)) }
                        }
                        if ("metaData" in fieldNames && !rows.isNull("metaData")) {
                            rows.getStruct("metaData")?.let { onMetaData(readMetaData(it)) }
                        }
                        if ("add" in fieldNames && !rows.isNull("add")) {
                            rows.getStruct("add")?.let { onAdd(readAdd(it, includeStats)) }
                        }
                        if ("remove" in fieldNames && !rows.isNull("remove")) {
                            rows.getStruct("remove")?.let { onRemove(readRemove(it)) }
                        }
                        if ("domainMetadata" in fieldNames && !rows.isNull("domainMetadata")) {
                            rows.getStruct("domainMetadata")?.let { onDomainMetadata(readDomainMetadata(it)) }
                        }
                        if ("sidecar" in fieldNames && !rows.isNull("sidecar")) {
                            rows.getStruct("sidecar")?.let { onSidecar(readSidecar(it)) }
                        }
                    }
                }
        }
    }

    private fun buildProjectionPaths(schema: FileSchema, includeStats: Boolean): List<String> {
        val rootChildren = schema.rootNode.children()
        val childByName = rootChildren.associateBy { it.name() }
        val cols = ArrayList<String>()

        fun addStructSubfields(topName: String, desiredChildren: List<String>) {
            val node = childByName[topName] ?: return
            if (node is SchemaNode.GroupNode) {
                val existing = node.children().mapTo(HashSet()) { it.name() }
                for (sub in desiredChildren) {
                    if (sub in existing) {
                        cols += "$topName.$sub"
                    }
                }
            } else {
                cols += topName
            }
        }

        addStructSubfields(
            "add",
            buildList {
                add("path")
                add("size")
                add("partitionValues")
                add("modificationTime")
                add("dataChange")
                add("deletionVector")
                if (includeStats) add("stats")
            },
        )
        addStructSubfields("remove", listOf("path", "deletionVector"))
        addStructSubfields("metaData", listOf("id", "name", "description", "partitionColumns", "schemaString", "configuration"))
        addStructSubfields("protocol", listOf("minReaderVersion", "minWriterVersion", "readerFeatures", "writerFeatures"))
        addStructSubfields("domainMetadata", listOf("domain", "configuration", "removed"))
        addStructSubfields("sidecar", listOf("path", "sizeInBytes", "modificationTime"))
        return cols
    }

    private fun readProtocol(s: PqStruct): DeltaProtocol {
        val names = collectFieldNames(s)
        val minReader = s.safeInt("minReaderVersion", names) ?: 1
        val minWriter = s.safeInt("minWriterVersion", names) ?: 1
        val readerFeatures = s.safeStringList("readerFeatures", names).toSet()
        val writerFeatures = s.safeStringList("writerFeatures", names).toSet()
        return DeltaProtocol(minReader, minWriter, readerFeatures, writerFeatures)
    }

    private fun readMetaData(s: PqStruct): DeltaMetaData {
        val names = collectFieldNames(s)
        return DeltaMetaData(
            id = s.safeString("id", names) ?: "",
            name = s.safeString("name", names),
            description = s.safeString("description", names),
            partitionColumns = s.safeStringList("partitionColumns", names),
            schemaString = s.safeString("schemaString", names),
            configuration = s.safeStringMap("configuration", names).mapValues { it.value ?: "" },
        )
    }

    private fun readAdd(s: PqStruct, includeStats: Boolean): DeltaAddFile {
        val names = collectFieldNames(s)
        val dv = if ("deletionVector" in names && !s.isNull("deletionVector")) {
            s.getStruct("deletionVector")?.let { readDeletionVector(it) }
        } else {
            null
        }
        return DeltaAddFile(
            rawPath = s.safeString("path", names) ?: "",
            size = s.safeLong("size", names) ?: 0L,
            partitionValues = s.safeStringMap("partitionValues", names),
            modificationTime = s.safeLong("modificationTime", names) ?: 0L,
            dataChange = s.safeBool("dataChange", names) ?: true,
            statsJson = if (includeStats) s.safeString("stats", names) else null,
            deletionVector = dv,
        )
    }

    private fun readRemove(s: PqStruct): DeltaRemoveFile {
        val names = collectFieldNames(s)
        val dv = if ("deletionVector" in names && !s.isNull("deletionVector")) {
            s.getStruct("deletionVector")?.let { readDeletionVector(it) }
        } else {
            null
        }
        return DeltaRemoveFile(
            rawPath = s.safeString("path", names) ?: "",
            deletionVector = dv,
        )
    }

    private fun readDeletionVector(s: PqStruct): DeletionVectorDescriptor {
        val names = collectFieldNames(s)
        return DeletionVectorDescriptor(
            storageType = s.safeString("storageType", names) ?: "",
            pathOrInlineDv = s.safeString("pathOrInlineDv", names) ?: "",
            offset = s.safeInt("offset", names),
            sizeInBytes = s.safeInt("sizeInBytes", names) ?: 0,
            cardinality = s.safeLong("cardinality", names) ?: 0L,
        )
    }

    private fun readDomainMetadata(s: PqStruct): DeltaDomainMetadata {
        val names = collectFieldNames(s)
        return DeltaDomainMetadata(
            domain = s.safeString("domain", names) ?: "",
            configuration = s.safeString("configuration", names) ?: "",
            removed = s.safeBool("removed", names) ?: false,
        )
    }

    private fun readSidecar(s: PqStruct): DeltaSidecarFile {
        val names = collectFieldNames(s)
        return DeltaSidecarFile(
            path = s.safeString("path", names) ?: "",
            sizeInBytes = s.safeLong("sizeInBytes", names) ?: 0L,
            modificationTime = s.safeLong("modificationTime", names) ?: 0L,
        )
    }

    private fun collectFieldNames(accessor: FieldAccessor): Set<String> {
        val count = accessor.fieldCount
        val set = HashSet<String>(count * 2)
        for (i in 0 until count) {
            set += accessor.getFieldName(i)
        }
        return set
    }

    private fun FieldAccessor.safeString(name: String, names: Set<String>): String? {
        if (name !in names || isNull(name)) return null
        return try {
            getString(name)
        } catch (_: Exception) {
            getValue(name)?.toString()
        }
    }

    private fun FieldAccessor.safeLong(name: String, names: Set<String>): Long? {
        if (name !in names || isNull(name)) return null
        return (getValue(name) as? Number)?.toLong()
    }

    private fun FieldAccessor.safeInt(name: String, names: Set<String>): Int? {
        if (name !in names || isNull(name)) return null
        return (getValue(name) as? Number)?.toInt()
    }

    private fun FieldAccessor.safeBool(name: String, names: Set<String>): Boolean? {
        if (name !in names || isNull(name)) return null
        return getBoolean(name)
    }

    private fun StructAccessor.safeStringList(name: String, names: Set<String>): List<String> {
        if (name !in names || isNull(name)) return emptyList()
        val list: PqList = getList(name) ?: return emptyList()
        return list.strings() ?: emptyList()
    }

    private fun StructAccessor.safeStringMap(name: String, names: Set<String>): Map<String, String?> {
        if (name !in names || isNull(name)) return emptyMap()
        val map: PqMap = getMap(name) ?: return emptyMap()
        val result = LinkedHashMap<String, String?>(map.size())
        for (entry in map.entries) {
            val k = entry.key?.toString() ?: continue
            val v = if (entry.isValueNull) null else entry.value?.toString()
            result[k] = v
        }
        return result
    }
}
