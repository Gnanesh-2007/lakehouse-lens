package com.lakehouselens.iceberg

import com.lakehouselens.model.DeleteOverheadSummary
import com.lakehouselens.model.FileColumnarStore
import com.lakehouselens.model.FileColumnarStoreBuilder
import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.RefType
import com.lakehouselens.model.ResolutionMethod
import com.lakehouselens.model.SchemaField
import com.lakehouselens.model.SchemaVersion
import com.lakehouselens.model.SnapshotNode
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableHealthMode
import com.lakehouselens.model.TableRef
import com.lakehouselens.model.TableSnapshotState
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.TableStorage
import org.apache.iceberg.BaseTable
import org.apache.iceberg.DataFile
import org.apache.iceberg.DeleteFile
import org.apache.iceberg.FileContent
import org.apache.iceberg.ManifestContent
import org.apache.iceberg.ManifestFile
import org.apache.iceberg.ManifestFiles
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Snapshot
import org.apache.iceberg.StaticTableOperations
import org.apache.iceberg.TableMetadata
import org.apache.iceberg.TableMetadataParser
import org.apache.iceberg.types.Type
import org.apache.iceberg.types.Types
import java.util.concurrent.Callable
import java.util.concurrent.Executors

data class IcebergInspectContext(
    val table: BaseTable,
    val metadata: TableMetadata,
    val snapshotState: TableSnapshotState,
    val recordedBoundsByFile: Map<String, FileBoundsInfo> = emptyMap(),
)

data class FileBoundsInfo(
    val lowerBounds: Map<Int, java.nio.ByteBuffer>,
    val upperBounds: Map<Int, java.nio.ByteBuffer>,
)

data class IcebergFastSummary(
    val tableId: String,
    val resolvedMetadataPath: String,
    val resolutionMethod: ResolutionMethod,
    val currentSnapshotId: Long,
    val totalManifestCount: Int,
    val summaryTotalDataFiles: Long?,
    val summaryTotalBytes: Long?,
    val summaryTotalRecords: Long?,
    val warnings: List<String>,
)

/**
 * Zero-cluster Apache Iceberg inspector built on `iceberg-core` [StaticTableOperations] + [BaseTable]
 * and [StorageBackedFileIO]. Zero Hadoop, zero Spark.
 */
object IcebergInspector {

    private const val MANIFEST_CONCURRENCY = 8

    fun readFastSummary(
        storage: TableStorage,
        explicitMetadataPath: String? = null,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): IcebergFastSummary = withContextClassLoader {
        cancellation.throwIfCancelled()
        val resolved = IcebergMetadataResolver.resolve(storage, explicitMetadataPath, cancellation)
        val initialIo = StorageBackedFileIO(storage, cancellation)
        val metadata = TableMetadataParser.read(initialIo.newInputFile(resolved.metadataPath))
        val rebasedStorage = registerRecordedLocations(storage, metadata)
        val io = StorageBackedFileIO(rebasedStorage, cancellation)
        val current = metadata.currentSnapshot()
        val manifestCount = current?.allManifests(io)?.size ?: 0
        val summary = current?.summary() ?: emptyMap()

        IcebergFastSummary(
            tableId = rebasedStorage.rootUri.substringAfterLast('/'),
            resolvedMetadataPath = resolved.metadataPath,
            resolutionMethod = resolved.method,
            currentSnapshotId = current?.snapshotId() ?: -1L,
            totalManifestCount = manifestCount,
            summaryTotalDataFiles = summary["total-data-files"]?.toLongOrNull(),
            summaryTotalBytes = summary["total-files-size"]?.toLongOrNull(),
            summaryTotalRecords = summary["total-records"]?.toLongOrNull(),
            warnings = resolved.warnings,
        )
    }

    fun inspect(
        storage: TableStorage,
        explicitMetadataPath: String? = null,
        requestedSnapshotId: Long? = null,
        maxExactFiles: Int = FileColumnarStore.DEFAULT_MAX_EXACT_FILES,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): TableSnapshotState =
        inspectWithContext(
            storage = storage,
            explicitMetadataPath = explicitMetadataPath,
            requestedSnapshotId = requestedSnapshotId,
            maxExactFiles = maxExactFiles,
            cancellation = cancellation,
        ).snapshotState

    fun inspectWithContext(
        storage: TableStorage,
        explicitMetadataPath: String? = null,
        requestedSnapshotId: Long? = null,
        maxExactFiles: Int = FileColumnarStore.DEFAULT_MAX_EXACT_FILES,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): IcebergInspectContext = withContextClassLoader {
        cancellation.throwIfCancelled()

        val resolved = IcebergMetadataResolver.resolve(storage, explicitMetadataPath, cancellation)
        val initialIo = StorageBackedFileIO(storage, cancellation)
        val metadata = TableMetadataParser.read(initialIo.newInputFile(resolved.metadataPath))

        val rebasedStorage = registerRecordedLocations(storage, metadata)
        val io = StorageBackedFileIO(rebasedStorage, cancellation)
        val ops = StaticTableOperations(metadata, io)
        val tableName = rebasedStorage.rootUri.substringAfterLast('/').ifBlank { "iceberg_table" }
        val table = BaseTable(ops, tableName)

        val refsBySnap = HashMap<Long, MutableList<TableRef>>()
        val allRefs = ArrayList<TableRef>()
        for ((name, ref) in metadata.refs()) {
            val tableRef = TableRef(
                name = name,
                type = if (ref.isBranch) RefType.BRANCH else RefType.TAG,
                snapshotId = ref.snapshotId(),
            )
            allRefs += tableRef
            refsBySnap.getOrPut(ref.snapshotId()) { ArrayList() } += tableRef
        }

        val snapshotNodes = metadata.snapshots().map { snap ->
            val sum = snap.summary() ?: emptyMap()
            SnapshotNode(
                id = snap.snapshotId(),
                parentId = snap.parentId(),
                timestampMs = snap.timestampMillis(),
                operation = snap.operation() ?: "unknown",
                schemaId = snap.schemaId(),
                summary = sum,
                manifestListPath = snap.manifestListLocation(),
                totalFiles = sum["total-data-files"]?.toLongOrNull(),
                totalBytes = sum["total-files-size"]?.toLongOrNull(),
                totalRecords = sum["total-records"]?.toLongOrNull(),
                addedFiles = sum["added-data-files"]?.toLongOrNull(),
                deletedFiles = sum["deleted-data-files"]?.toLongOrNull(),
                refs = refsBySnap[snap.snapshotId()] ?: emptyList(),
            )
        }

        val schemaVersions = metadata.schemas().map { schema ->
            SchemaVersion(
                schemaId = schema.schemaId(),
                fields = convertFields(schema.columns()),
            )
        }

        val targetSnapshot: Snapshot? = when {
            requestedSnapshotId != null -> metadata.snapshot(requestedSnapshotId)
                ?: throw IllegalArgumentException("Snapshot $requestedSnapshotId not found in ${resolved.metadataPath}")
            else -> metadata.currentSnapshot()
        }

        val storeBuilder = FileColumnarStoreBuilder(maxExactFiles)
        val specsById = metadata.specsById()
        val warnings = resolved.warnings.toMutableList()
        val boundsByFile = HashMap<String, FileBoundsInfo>()

        var posDeleteCount = 0L
        var eqDeleteCount = 0L
        var exactDeletedRows = 0L
        val referencedPosDeletesByDataPath = HashMap<String, Int>()
        val partitionDeletes = HashMap<Pair<Int, String>, Int>()
        val dataFilesBufferedForOverlays = ArrayList<BufferedDataFile>()

        if (targetSnapshot != null) {
            val manifests = targetSnapshot.allManifests(io)
            val pool = Executors.newFixedThreadPool(MANIFEST_CONCURRENCY.coerceAtMost(manifests.size.coerceAtLeast(1)))
            try {
                val tasks = manifests.map { mf ->
                    Callable<ManifestBatch> {
                        cancellation.throwIfCancelled()
                        readSingleManifest(mf, io, specsById, rebasedStorage, cancellation)
                    }
                }
                val futures = pool.invokeAll(tasks)
                for (future in futures) {
                    cancellation.throwIfCancelled()
                    val batch = future.get()
                    for (del in batch.deleteEntries) {
                        if (del.contentType == FileContentType.POS_DELETE) posDeleteCount++ else eqDeleteCount++
                        if (del.recordCount > 0L) exactDeletedRows += del.recordCount
                        if (del.referencedDataFile != null) {
                            val relRef = rebasedStorage.pathRebaser.toRelative(del.referencedDataFile)
                            referencedPosDeletesByDataPath[relRef] =
                                (referencedPosDeletesByDataPath[relRef] ?: 0) + 1
                        } else {
                            val key = del.specId to del.partitionDisplay
                            partitionDeletes[key] = (partitionDeletes[key] ?: 0) + 1
                        }
                    }
                    for (data in batch.dataEntries) {
                        dataFilesBufferedForOverlays += data
                        if (data.lowerBounds.isNotEmpty() || data.upperBounds.isNotEmpty()) {
                            boundsByFile[data.relPath] = FileBoundsInfo(data.lowerBounds, data.upperBounds)
                        }
                    }
                }
            } finally {
                pool.shutdownNow()
            }

            // Append data files first with accurate delete overlays, then delete files
            for (d in dataFilesBufferedForOverlays) {
                val exactFileDeletes = referencedPosDeletesByDataPath[d.relPath] ?: 0
                val partLevelDeletes = partitionDeletes[d.specId to d.partitionDisplay] ?: 0
                val overlayCount = if (exactFileDeletes > 0) exactFileDeletes else partLevelDeletes
                storeBuilder.append(
                    path = d.relPath,
                    sizeBytes = d.sizeBytes,
                    recordCount = d.recordCount,
                    specId = d.specId,
                    partitionDisplay = d.partitionDisplay,
                    addedSnapshotId = d.addedSnapshotId,
                    deletedRowCount = 0L,
                    deleteOverlayCount = overlayCount,
                    hasDeletionVector = false,
                    contentType = FileContentType.DATA,
                )
            }

            // Also append delete files to store (counted in delete summaries)
            if (posDeleteCount + eqDeleteCount > 0L) {
                for (mf in manifests.filter { it.content() == ManifestContent.DELETES }) {
                    cancellation.throwIfCancelled()
                    ManifestFiles.readDeleteManifest(mf, io, specsById).use { reader ->
                        for (del in reader) {
                            cancellation.throwIfCancelled()
                            val spec = specsById[del.specId()]
                            val partDisplay = formatPartition(spec, del.partition())
                            val cType = if (del.content() == FileContent.EQUALITY_DELETES) {
                                FileContentType.EQ_DELETE
                            } else {
                                FileContentType.POS_DELETE
                            }
                            storeBuilder.append(
                                path = rebasedStorage.pathRebaser.toRelative(del.location()),
                                sizeBytes = del.fileSizeInBytes(),
                                recordCount = del.recordCount(),
                                specId = del.specId(),
                                partitionDisplay = partDisplay,
                                addedSnapshotId = mf.snapshotId() ?: -1L,
                                deletedRowCount = del.recordCount().coerceAtLeast(0L),
                                deleteOverlayCount = 0,
                                hasDeletionVector = del.contentOffset() != null,
                                contentType = cType,
                            )
                        }
                    }
                }
            }
        }

        val store = storeBuilder.build()

        val activeSpecIds = store.streamingAggregates.partitionStats.map { it.partition.specId }.toSet()
        val hasPartitionedSpec = activeSpecIds.any { id -> specsById[id]?.isPartitioned == true } ||
            metadata.spec().isPartitioned
        val healthMode = if (hasPartitionedSpec) TableHealthMode.PARTITIONED else TableHealthMode.UNPARTITIONED

        val estimatedAffected = if (eqDeleteCount > 0L) {
            store.totalObservedDataFiles
        } else {
            dataFilesBufferedForOverlays.count { d ->
                val exact = referencedPosDeletesByDataPath[d.relPath] ?: 0
                val part = partitionDeletes[d.specId to d.partitionDisplay] ?: 0
                exact > 0 || part > 0
            }.toLong()
        }

        val isEstimate = eqDeleteCount > 0L || (posDeleteCount > 0L && referencedPosDeletesByDataPath.isEmpty())
        val deleteNote = when {
            eqDeleteCount > 0L ->
                "$eqDeleteCount equality delete file(s) and $posDeleteCount positional delete file(s) active; equality-delete impact is an estimate because runtime join cardinality cannot be computed from metadata alone."
            posDeleteCount > 0L ->
                "$posDeleteCount positional delete file(s) referencing ~$exactDeletedRows row(s)."
            else ->
                "No delete files active on this Iceberg snapshot."
        }

        val deleteSummary = DeleteOverheadSummary(
            positionDeleteFiles = posDeleteCount,
            equalityDeleteFiles = eqDeleteCount,
            deletionVectorCount = store.totalObservedDeletionVectors,
            exactDeletedRows = if (eqDeleteCount == 0L) exactDeletedRows else null,
            estimatedAffectedDataFiles = estimatedAffected,
            isEstimate = isEstimate,
            note = deleteNote,
        )

        val state = TableSnapshotState(
            tableId = tableName,
            format = TableFormat.ICEBERG,
            rootLocation = rebasedStorage.rootUri,
            resolvedMetadataPath = resolved.metadataPath,
            resolutionMethod = resolved.method,
            healthMode = healthMode,
            currentSnapshotId = targetSnapshot?.snapshotId() ?: -1L,
            snapshots = snapshotNodes,
            refs = allRefs,
            schemas = schemaVersions,
            files = store,
            deleteSummary = deleteSummary,
            warnings = warnings,
        )

        return IcebergInspectContext(
            table = table,
            metadata = metadata,
            snapshotState = state,
            recordedBoundsByFile = boundsByFile,
        )
    }

    private data class BufferedDataFile(
        val relPath: String,
        val sizeBytes: Long,
        val recordCount: Long,
        val specId: Int,
        val partitionDisplay: String,
        val addedSnapshotId: Long,
        val lowerBounds: Map<Int, java.nio.ByteBuffer>,
        val upperBounds: Map<Int, java.nio.ByteBuffer>,
    )

    private data class BufferedDeleteFile(
        val contentType: FileContentType,
        val recordCount: Long,
        val specId: Int,
        val partitionDisplay: String,
        val referencedDataFile: String?,
    )

    private data class ManifestBatch(
        val dataEntries: List<BufferedDataFile>,
        val deleteEntries: List<BufferedDeleteFile>,
    )

    private fun readSingleManifest(
        mf: ManifestFile,
        io: StorageBackedFileIO,
        specsById: Map<Int, PartitionSpec>,
        storage: TableStorage,
        cancellation: CancellationSignal,
    ): ManifestBatch = withContextClassLoader {
        val dataList = ArrayList<BufferedDataFile>()
        val delList = ArrayList<BufferedDeleteFile>()
        val mfSnapId = mf.snapshotId() ?: -1L

        if (mf.content() == ManifestContent.DATA) {
            ManifestFiles.read(mf, io, specsById).use { reader ->
                for (df: DataFile in reader) {
                    cancellation.throwIfCancelled()
                    val spec = specsById[df.specId()]
                    val partDisplay = formatPartition(spec, df.partition())
                    dataList += BufferedDataFile(
                        relPath = storage.pathRebaser.toRelative(df.location()),
                        sizeBytes = df.fileSizeInBytes(),
                        recordCount = df.recordCount(),
                        specId = df.specId(),
                        partitionDisplay = partDisplay,
                        addedSnapshotId = mfSnapId,
                        lowerBounds = df.lowerBounds() ?: emptyMap(),
                        upperBounds = df.upperBounds() ?: emptyMap(),
                    )
                }
            }
        } else {
            ManifestFiles.readDeleteManifest(mf, io, specsById).use { reader ->
                for (del: DeleteFile in reader) {
                    cancellation.throwIfCancelled()
                    val spec = specsById[del.specId()]
                    val partDisplay = formatPartition(spec, del.partition())
                    val cType = if (del.content() == FileContent.EQUALITY_DELETES) {
                        FileContentType.EQ_DELETE
                    } else {
                        FileContentType.POS_DELETE
                    }
                    delList += BufferedDeleteFile(
                        contentType = cType,
                        recordCount = del.recordCount(),
                        specId = del.specId(),
                        partitionDisplay = partDisplay,
                        referencedDataFile = del.referencedDataFile(),
                    )
                }
            }
        }
        ManifestBatch(dataList, delList)
    }

    private fun registerRecordedLocations(storage: TableStorage, metadata: TableMetadata): TableStorage {
        val locations = LinkedHashSet<String>()
        metadata.location()?.takeIf { it.isNotBlank() }?.let { locations += it }
        metadata.previousFiles().forEach { logEntry ->
            val f = logEntry.file()
            val metaIdx = f.indexOf("/metadata/")
            if (metaIdx > 0) {
                locations += f.substring(0, metaIdx)
            }
        }
        return storage.withRecordedLocations(locations.toList())
    }

    private fun formatPartition(spec: PartitionSpec?, partition: org.apache.iceberg.StructLike?): String {
        if (spec == null || spec.isUnpartitioned || partition == null) return ""
        return try {
            spec.partitionToPath(partition)
        } catch (_: Exception) {
            partition.toString()
        }
    }

    private fun convertFields(fields: List<Types.NestedField>): List<SchemaField> =
        fields.map { f ->
            val t = f.type()
            val children = if (t.isStructType) convertFields(t.asStructType().fields()) else emptyList()
            SchemaField(
                id = f.fieldId(),
                name = f.name(),
                physicalName = null,
                typeString = formatType(t),
                nullable = f.isOptional,
                doc = f.doc(),
                children = children,
            )
        }

    private fun formatType(type: Type): String = when {
        type.isStructType -> {
            val inner = type.asStructType().fields().joinToString(", ") { "${it.name()}:${formatType(it.type())}" }
            "struct<$inner>"
        }
        type.isListType -> "list<${formatType(type.asListType().elementType())}>"
        type.isMapType -> "map<${formatType(type.asMapType().keyType())}, ${formatType(type.asMapType().valueType())}>"
        else -> type.toString()
    }
}
