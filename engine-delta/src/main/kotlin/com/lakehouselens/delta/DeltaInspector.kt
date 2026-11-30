package com.lakehouselens.delta

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.lakehouselens.model.DeleteOverheadSummary
import com.lakehouselens.model.FileColumnarStoreBuilder
import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.ResolutionMethod
import com.lakehouselens.model.SchemaField
import com.lakehouselens.model.SchemaVersion
import com.lakehouselens.model.SnapshotNode
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableHealthMode
import com.lakehouselens.model.TableSnapshotState
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.TableStorage
import java.util.TreeMap

data class DeltaReplayContext(
    val activeFiles: Map<DeltaFileKey, DeltaAddFile>,
    val columnMapping: DeltaColumnMapping,
    val metadata: DeltaMetaData,
    val protocol: DeltaProtocol?,
    val snapshotState: TableSnapshotState,
    val statsLoaded: Boolean = false,
)

/**
 * Zero-cluster, Hadoop-free Delta Lake log replay & diagnostics reader.
 *
 * Supports:
 * - Single-part V1, multipart V1 (with incomplete fallback), and V2 checkpoints (+ `_sidecars/`)
 * - JSON commit replay & time travel to any version
 * - `.crc` checksum fast-paint summary
 * - `(path, deletionVector.uniqueId)` reconciliation and exact deleted-row cardinality
 * - Physical-to-logical column mapping (`name` / `id` modes)
 * - Liquid Clustering (`domainMetadata`) and Z-Order health-mode detection
 * - Strict protocol gating (`minReaderVersion` / `readerFeatures`)
 */
class DeltaInspector(
    private val checkpointReader: DeltaParquetCheckpointReader = HardwoodDeltaCheckpointReader(),
) {
    private val mapper = ObjectMapper()

    fun inspect(
        storage: TableStorage,
        requestedVersion: Long? = null,
        includeStats: Boolean = false,
        maxExactFiles: Int = 250_000,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): TableSnapshotState =
        inspectWithContext(storage, requestedVersion, includeStats, maxExactFiles, cancellation).snapshotState

    fun inspectWithContext(
        storage: TableStorage,
        requestedVersion: Long? = null,
        includeStats: Boolean = false,
        maxExactFiles: Int = 250_000,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): DeltaReplayContext {
        cancellation.throwIfCancelled()

        val discovery = DeltaCheckpointSelector.discover(storage, requestedVersion, cancellation)
        val warnings = discovery.warnings.toMutableList()

        val activeFiles = LinkedHashMap<DeltaFileKey, DeltaAddFile>()
        var latestProtocol: DeltaProtocol? = null
        var latestMetadata = DeltaMetaData()
        val domainConfigs = LinkedHashMap<String, String>()
        val snapshotsByVersion = LinkedHashMap<Long, SnapshotNode>()
        // Keyed chronologically by table version so checkpoint + commit JSON schemas never invert order
        val schemaByVersion = TreeMap<Long, Pair<String, List<SchemaField>>>()
        var hasSeenZOrder = false

        val startCommitVersion: Long
        val checkpoint = discovery.selectedCheckpoint

        // 1. Load checkpoint if selected
        if (checkpoint != null) {
            val sidecarsToRead = ArrayList<String>()
            for (partPath in checkpoint.partPaths) {
                cancellation.throwIfCancelled()
                when (checkpoint.format) {
                    CheckpointFormat.V2_JSON -> {
                        val bytes = storage.readBytes(partPath, cancellation)
                        consumeJsonLines(
                            bytes = bytes,
                            version = checkpoint.version,
                            activeFiles = activeFiles,
                            onProtocol = { latestProtocol = it },
                            onMetaData = { meta ->
                                latestMetadata = meta
                                val s = meta.schemaString
                                if (!s.isNullOrBlank()) {
                                    val mapping = DeltaColumnMapping.parse(s, meta.configuration)
                                    schemaByVersion[checkpoint.version] = s to mapping.fields
                                }
                            },
                            onCommitInfo = { },
                            onDomainMetadata = { dm ->
                                if (dm.removed) domainConfigs.remove(dm.domain) else domainConfigs[dm.domain] = dm.configuration
                            },
                            onSidecar = { sidecarsToRead += "_delta_log/_sidecars/${it.path}" },
                        )
                    }
                    else -> {
                        val localPart = storage.materializeLocalFile(partPath, cancellation)
                        checkpointReader.readCheckpointFile(
                            localFile = localPart,
                            includeStats = includeStats,
                            cancellation = cancellation,
                            onProtocol = { latestProtocol = it },
                            onMetaData = { meta ->
                                latestMetadata = meta
                                val s = meta.schemaString
                                if (!s.isNullOrBlank()) {
                                    val mapping = DeltaColumnMapping.parse(s, meta.configuration)
                                    schemaByVersion[checkpoint.version] = s to mapping.fields
                                }
                            },
                            onAdd = { add -> activeFiles[add.key] = add },
                            onRemove = { rem -> activeFiles.remove(rem.key) },
                            onDomainMetadata = { dm ->
                                if (dm.removed) domainConfigs.remove(dm.domain) else domainConfigs[dm.domain] = dm.configuration
                            },
                            onSidecar = { sidecarsToRead += "_delta_log/_sidecars/${it.path}" },
                        )
                    }
                }
            }

            // Read V2 checkpoint sidecar Parquet files
            for (sidecarPath in sidecarsToRead) {
                cancellation.throwIfCancelled()
                val localSidecar = storage.materializeLocalFile(sidecarPath, cancellation)
                checkpointReader.readCheckpointFile(
                    localFile = localSidecar,
                    includeStats = includeStats,
                    cancellation = cancellation,
                    onProtocol = { latestProtocol = it },
                    onMetaData = { },
                    onAdd = { add -> activeFiles[add.key] = add },
                    onRemove = { rem -> activeFiles.remove(rem.key) },
                    onDomainMetadata = { },
                    onSidecar = { },
                )
            }

            // Check protocol immediately after checkpoint load
            latestProtocol?.let { validateProtocol(it) }
            startCommitVersion = checkpoint.version + 1L
        } else {
            startCommitVersion = 0L
        }

        // 2. Apply any .compacted.json ranges covering [nextReplayVersion .. targetVersion]
        var nextReplayVersion = startCommitVersion
        val applicableCompacted = discovery.compactedRanges
            .filter { it.startVersion >= nextReplayVersion && it.endVersion <= discovery.targetVersion }
        for (cr in applicableCompacted) {
            if (cr.startVersion == nextReplayVersion) {
                cancellation.throwIfCancelled()
                val cBytes = storage.readBytes(cr.path, cancellation)
                consumeJsonLines(
                    bytes = cBytes,
                    version = cr.endVersion,
                    activeFiles = activeFiles,
                    onProtocol = { proto ->
                        latestProtocol = proto
                        validateProtocol(proto)
                    },
                    onMetaData = { meta ->
                        latestMetadata = meta
                        val s = meta.schemaString
                        if (!s.isNullOrBlank()) {
                            val mapping = DeltaColumnMapping.parse(s, meta.configuration)
                            schemaByVersion[cr.endVersion] = s to mapping.fields
                        }
                    },
                    onCommitInfo = { },
                    onDomainMetadata = { dm ->
                        if (dm.removed) domainConfigs.remove(dm.domain) else domainConfigs[dm.domain] = dm.configuration
                    },
                    onSidecar = { },
                )
                nextReplayVersion = cr.endVersion + 1L
            }
        }

        // 3. Collect commit timeline metadata for ALL discovered versions up to targetVersion
        //    while replaying file add/remove actions ONLY from nextReplayVersion..targetVersion
        val sortedVersions = discovery.commitJsonByVersion.keys
            .filter { it <= discovery.targetVersion }
            .sorted()

        for (ver in sortedVersions) {
            cancellation.throwIfCancelled()
            val commitPath = discovery.commitJsonByVersion.getValue(ver)
            val bytes = storage.readBytes(commitPath, cancellation)
            val shouldReplayFiles = ver >= nextReplayVersion

            var commitInfo: DeltaCommitInfo? = null
            var addedCount = 0L
            var removedCount = 0L

            consumeJsonLines(
                bytes = bytes,
                version = ver,
                activeFiles = if (shouldReplayFiles) activeFiles else null,
                onProtocol = { proto ->
                    if (shouldReplayFiles || latestProtocol == null) {
                        latestProtocol = proto
                        validateProtocol(proto)
                    }
                },
                onMetaData = { meta ->
                    if (shouldReplayFiles || latestMetadata.schemaString == null) {
                        latestMetadata = meta
                    }
                    val s = meta.schemaString
                    if (!s.isNullOrBlank()) {
                        val mapping = DeltaColumnMapping.parse(s, meta.configuration)
                        schemaByVersion[ver] = s to mapping.fields
                    }
                },
                onCommitInfo = { info ->
                    commitInfo = info
                    if (info.operation.equals("OPTIMIZE", ignoreCase = true) &&
                        info.operationParameters["zOrderBy"]?.isNotBlank() == true &&
                        info.operationParameters["zOrderBy"] != "[]"
                    ) {
                        hasSeenZOrder = true
                    }
                },
                onDomainMetadata = { dm ->
                    if (shouldReplayFiles) {
                        if (dm.removed) domainConfigs.remove(dm.domain) else domainConfigs[dm.domain] = dm.configuration
                    }
                },
                onSidecar = { },
                onAddCounted = { addedCount++ },
                onRemoveCounted = { removedCount++ },
            )

            // Cross-check CRC if available for fast summary numbers on historical snapshots
            val crcSummary = discovery.crcPathByVersion[ver]?.let { crcPath ->
                tryParseCrc(ver, storage.readBytes(crcPath, cancellation))
            }

            val ts = commitInfo?.inCommitTimestampMs ?: commitInfo?.timestampMs ?: 0L
            val op = commitInfo?.operation ?: "COMMIT"
            val metrics = commitInfo?.operationMetrics ?: emptyMap()

            snapshotsByVersion[ver] = SnapshotNode(
                id = ver,
                parentId = if (ver > 0L) ver - 1L else null,
                timestampMs = ts,
                operation = op,
                schemaId = null, // assigned chronologically below
                summary = metrics,
                totalFiles = crcSummary?.numFiles
                    ?: if (ver == discovery.targetVersion) activeFiles.size.toLong() else metrics["numFiles"]?.toLongOrNull(),
                totalBytes = crcSummary?.tableSizeBytes
                    ?: if (ver == discovery.targetVersion) activeFiles.values.sumOf { it.size } else metrics["numOutputBytes"]?.toLongOrNull(),
                totalRecords = metrics["numOutputRows"]?.toLongOrNull(),
                addedFiles = addedCount,
                deletedFiles = removedCount,
            )
        }

        // Ensure targetVersion node exists even if table was hydrated solely from checkpoint
        if (!snapshotsByVersion.containsKey(discovery.targetVersion)) {
            val totalBytes = activeFiles.values.sumOf { it.size }
            snapshotsByVersion[discovery.targetVersion] = SnapshotNode(
                id = discovery.targetVersion,
                parentId = (discovery.targetVersion - 1L).takeIf { it >= 0L },
                timestampMs = 0L,
                operation = "CHECKPOINT",
                schemaId = null,
                totalFiles = activeFiles.size.toLong(),
                totalBytes = totalBytes,
            )
        }

        // Deduplicate schemas chronologically and bind exact schemaId to each SnapshotNode
        val schemas = ArrayList<SchemaVersion>()
        val versionToSchemaId = TreeMap<Long, Int>()
        var prevSchemaStr: String? = null
        for ((ver, pair) in schemaByVersion) {
            if (pair.first != prevSchemaStr) {
                val id = schemas.size
                schemas += SchemaVersion(id, pair.second)
                prevSchemaStr = pair.first
            }
            versionToSchemaId[ver] = schemas.size - 1
        }

        val orderedSnapshots = snapshotsByVersion.values
            .sortedBy { it.id }
            .map { node ->
                val activeSchemaId = versionToSchemaId.floorEntry(node.id)?.value
                    ?: schemas.firstOrNull()?.schemaId
                node.copy(schemaId = activeSchemaId)
            }

        val columnMapping = DeltaColumnMapping.parse(latestMetadata.schemaString, latestMetadata.configuration)
        if (schemas.isEmpty() && columnMapping.fields.isNotEmpty()) {
            schemas += SchemaVersion(0, columnMapping.fields)
        }

        val isLiquidClustered = domainConfigs.keys.any {
            it.equals("delta.clustering", ignoreCase = true) ||
                it.startsWith("delta.clustering", ignoreCase = true)
        }

        val logicalPartitionCols = latestMetadata.partitionColumns.map { columnMapping.toLogicalTopLevel(it) }
        val healthMode = when {
            isLiquidClustered -> TableHealthMode.LIQUID_CLUSTERED
            hasSeenZOrder -> TableHealthMode.Z_ORDERED
            logicalPartitionCols.isNotEmpty() -> TableHealthMode.PARTITIONED
            else -> TableHealthMode.UNPARTITIONED
        }

        val storeBuilder = FileColumnarStoreBuilder(maxExactFiles)
        var dvCount = 0L
        var exactDeletedRows = 0L
        var affectedFiles = 0L

        for (add in activeFiles.values) {
            val partDisplay = if (logicalPartitionCols.isEmpty() && add.partitionValues.isEmpty()) {
                ""
            } else {
                formatPartitionValues(add.partitionValues, logicalPartitionCols, columnMapping)
            }
            val dv = add.deletionVector
            val deletedForFile = dv?.cardinality ?: 0L
            if (dv != null) {
                dvCount++
                affectedFiles++
                exactDeletedRows += deletedForFile
            }
            val numRecs = parseNumRecordsFromStats(add.statsJson)
            storeBuilder.append(
                path = add.decodedPath,
                sizeBytes = add.size,
                recordCount = numRecs,
                specId = 0,
                partitionDisplay = partDisplay,
                addedSnapshotId = -1L,
                deletedRowCount = deletedForFile,
                deleteOverlayCount = if (dv != null) 1 else 0,
                hasDeletionVector = dv != null,
                contentType = FileContentType.DATA,
            )
        }

        val store = storeBuilder.build()
        val deleteNote = if (dvCount > 0L) {
            "$dvCount Deletion Vector(s) logically delete $exactDeletedRows exact row(s) across $affectedFiles data file(s)."
        } else {
            "No Deletion Vectors active on this Delta version."
        }

        val deleteSummary = DeleteOverheadSummary(
            positionDeleteFiles = 0L,
            equalityDeleteFiles = 0L,
            deletionVectorCount = dvCount,
            exactDeletedRows = exactDeletedRows,
            estimatedAffectedDataFiles = affectedFiles,
            isEstimate = false,
            note = deleteNote,
        )

        val resolvedPath = checkpoint?.partPaths?.firstOrNull()
            ?: discovery.commitJsonByVersion[discovery.targetVersion]
            ?: "_delta_log"

        val state = TableSnapshotState(
            tableId = latestMetadata.name?.takeIf { it.isNotBlank() } ?: storage.rootUri.substringAfterLast('/'),
            format = TableFormat.DELTA,
            rootLocation = storage.rootUri,
            resolvedMetadataPath = resolvedPath,
            resolutionMethod = ResolutionMethod.DELTA_LOG_REPLAY,
            healthMode = healthMode,
            currentSnapshotId = discovery.targetVersion,
            snapshots = orderedSnapshots,
            refs = emptyList(),
            schemas = schemas,
            files = store,
            deleteSummary = deleteSummary,
            warnings = warnings,
        )

        return DeltaReplayContext(
            activeFiles = activeFiles,
            columnMapping = columnMapping,
            metadata = latestMetadata,
            protocol = latestProtocol,
            snapshotState = state,
            statsLoaded = includeStats,
        )
    }

    /** Fast summary read from `<version>.crc` for instant UI paint before full replay. */
    fun readCrcFastPath(
        storage: TableStorage,
        version: Long? = null,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): DeltaCrcSummary? {
        val discovery = DeltaCheckpointSelector.discover(storage, version, cancellation)
        val crcPath = discovery.crcPathByVersion[discovery.targetVersion] ?: return null
        return tryParseCrc(discovery.targetVersion, storage.readBytes(crcPath, cancellation))
    }

    private fun tryParseCrc(version: Long, bytes: ByteArray): DeltaCrcSummary? {
        return try {
            val root = mapper.readTree(bytes)
            val sizeBytes = root.path("tableSizeBytes").asLong(-1L)
            val numFiles = root.path("numFiles").asLong(-1L)
            if (sizeBytes < 0L || numFiles < 0L) return null
            val deletedOpt = if (root.has("numDeletedRecordsOpt") && !root.get("numDeletedRecordsOpt").isNull) {
                root.get("numDeletedRecordsOpt").asLong()
            } else {
                null
            }
            val histNode = root.path("fileSizeHistogram")
            val counts = if (histNode.has("fileCounts") && histNode.get("fileCounts").isArray) {
                histNode.get("fileCounts").map { it.asLong() }
            } else {
                null
            }
            val totals = if (histNode.has("totalBytes") && histNode.get("totalBytes").isArray) {
                histNode.get("totalBytes").map { it.asLong() }
            } else {
                null
            }
            DeltaCrcSummary(
                version = version,
                tableSizeBytes = sizeBytes,
                numFiles = numFiles,
                numDeletedRecordsOpt = deletedOpt,
                histogramFileCounts = counts,
                histogramTotalBytes = totals,
            )
        } catch (_: Exception) {
            null
        }
    }

    private fun consumeJsonLines(
        bytes: ByteArray,
        version: Long,
        activeFiles: MutableMap<DeltaFileKey, DeltaAddFile>?,
        onProtocol: (DeltaProtocol) -> Unit,
        onMetaData: (DeltaMetaData) -> Unit,
        onCommitInfo: (DeltaCommitInfo) -> Unit,
        onDomainMetadata: (DeltaDomainMetadata) -> Unit,
        onSidecar: (DeltaSidecarFile) -> Unit,
        onAddCounted: () -> Unit = {},
        onRemoveCounted: () -> Unit = {},
    ) {
        val text = bytes.toString(Charsets.UTF_8)
        for (line in text.lineSequence()) {
            if (line.isBlank()) continue
            val root = mapper.readTree(line)

            if (root.hasNonNull("protocol")) {
                onProtocol(parseProtocol(root.get("protocol")))
            }
            if (root.hasNonNull("metaData")) {
                onMetaData(parseMetaData(root.get("metaData")))
            }
            if (root.hasNonNull("add")) {
                onAddCounted()
                if (activeFiles != null) {
                    val add = parseAdd(root.get("add"))
                    activeFiles[add.key] = add
                }
            }
            if (root.hasNonNull("remove")) {
                onRemoveCounted()
                if (activeFiles != null) {
                    val rem = parseRemove(root.get("remove"))
                    activeFiles.remove(rem.key)
                }
            }
            if (root.hasNonNull("commitInfo")) {
                onCommitInfo(parseCommitInfo(version, root.get("commitInfo")))
            }
            if (root.hasNonNull("domainMetadata")) {
                val dm = root.get("domainMetadata")
                onDomainMetadata(
                    DeltaDomainMetadata(
                        domain = dm.path("domain").asText(""),
                        configuration = dm.path("configuration").asText(""),
                        removed = dm.path("removed").asBoolean(false),
                    )
                )
            }
            if (root.hasNonNull("sidecar")) {
                val sc = root.get("sidecar")
                onSidecar(
                    DeltaSidecarFile(
                        path = sc.path("path").asText(""),
                        sizeInBytes = sc.path("sizeInBytes").asLong(0L),
                        modificationTime = sc.path("modificationTime").asLong(0L),
                    )
                )
            }
        }
    }

    private fun parseProtocol(node: JsonNode): DeltaProtocol {
        val minReader = node.path("minReaderVersion").asInt(1)
        val minWriter = node.path("minWriterVersion").asInt(1)
        val readerFeatures = node.path("readerFeatures").takeIf { it.isArray }?.map { it.asText() }?.toSet() ?: emptySet()
        val writerFeatures = node.path("writerFeatures").takeIf { it.isArray }?.map { it.asText() }?.toSet() ?: emptySet()
        return DeltaProtocol(minReader, minWriter, readerFeatures, writerFeatures)
    }

    private fun parseMetaData(node: JsonNode): DeltaMetaData {
        val partCols = node.path("partitionColumns").takeIf { it.isArray }?.map { it.asText() } ?: emptyList()
        val configMap = LinkedHashMap<String, String>()
        node.path("configuration").fields().forEach { (k, v) -> configMap[k] = v.asText() }
        return DeltaMetaData(
            id = node.path("id").asText(""),
            name = node.path("name").takeIf { !it.isNull }?.asText(),
            description = node.path("description").takeIf { !it.isNull }?.asText(),
            partitionColumns = partCols,
            schemaString = node.path("schemaString").takeIf { !it.isNull }?.asText(),
            configuration = configMap,
        )
    }

    private fun parseAdd(node: JsonNode): DeltaAddFile {
        val partVals = LinkedHashMap<String, String?>()
        node.path("partitionValues").fields().forEach { (k, v) ->
            partVals[k] = if (v.isNull) null else v.asText()
        }
        val dvNode = node.path("deletionVector").takeIf { it.isObject && !it.isNull }
        val dv = dvNode?.let { parseDeletionVector(it) }
        val statsStr = node.path("stats").takeIf { !it.isNull && !it.isMissingNode }?.let {
            if (it.isTextual) it.asText() else it.toString()
        }
        return DeltaAddFile(
            rawPath = node.path("path").asText(""),
            size = node.path("size").asLong(0L),
            partitionValues = partVals,
            modificationTime = node.path("modificationTime").asLong(0L),
            dataChange = node.path("dataChange").asBoolean(true),
            statsJson = statsStr,
            deletionVector = dv,
        )
    }

    private fun parseRemove(node: JsonNode): DeltaRemoveFile {
        val dvNode = node.path("deletionVector").takeIf { it.isObject && !it.isNull }
        val dv = dvNode?.let { parseDeletionVector(it) }
        return DeltaRemoveFile(
            rawPath = node.path("path").asText(""),
            deletionVector = dv,
        )
    }

    private fun parseDeletionVector(node: JsonNode): DeletionVectorDescriptor {
        val offset = if (node.has("offset") && !node.get("offset").isNull) node.get("offset").asInt() else null
        return DeletionVectorDescriptor(
            storageType = node.path("storageType").asText(""),
            pathOrInlineDv = node.path("pathOrInlineDv").asText(""),
            offset = offset,
            sizeInBytes = node.path("sizeInBytes").asInt(0),
            cardinality = node.path("cardinality").asLong(0L),
        )
    }

    private fun parseCommitInfo(version: Long, node: JsonNode): DeltaCommitInfo {
        val opParams = LinkedHashMap<String, String>()
        node.path("operationParameters").fields().forEach { (k, v) ->
            opParams[k] = if (v.isTextual) v.asText() else v.toString()
        }
        val opMetrics = LinkedHashMap<String, String>()
        node.path("operationMetrics").fields().forEach { (k, v) ->
            opMetrics[k] = if (v.isTextual) v.asText() else v.toString()
        }
        val inCommitTs = if (node.has("inCommitTimestamp") && !node.get("inCommitTimestamp").isNull) {
            node.get("inCommitTimestamp").asLong()
        } else {
            null
        }
        return DeltaCommitInfo(
            version = version,
            timestampMs = node.path("timestamp").asLong(0L),
            inCommitTimestampMs = inCommitTs,
            operation = node.path("operation").asText("WRITE"),
            operationParameters = opParams,
            operationMetrics = opMetrics,
        )
    }

    private fun parseNumRecordsFromStats(statsJson: String?): Long {
        if (statsJson.isNullOrBlank()) return -1L
        return try {
            val root = mapper.readTree(statsJson)
            if (root.has("numRecords") && root.get("numRecords").isNumber) {
                root.get("numRecords").asLong()
            } else {
                -1L
            }
        } catch (_: Exception) {
            -1L
        }
    }

    private fun formatPartitionValues(
        rawPartitionValues: Map<String, String?>,
        logicalPartitionCols: List<String>,
        mapping: DeltaColumnMapping,
    ): String {
        val logicalMap = LinkedHashMap<String, String?>()
        for ((k, v) in rawPartitionValues) {
            logicalMap[mapping.toLogicalTopLevel(k)] = v
        }
        val orderedKeys = if (logicalPartitionCols.isNotEmpty()) {
            logicalPartitionCols
        } else {
            logicalMap.keys.sorted()
        }
        return orderedKeys.joinToString(", ") { col ->
            val v = logicalMap[col]
            "$col=${v ?: "null"}"
        }
    }

    companion object {
        val SUPPORTED_READER_FEATURES: Set<String> = setOf(
            "columnMapping",
            "deletionVectors",
            "timestampNtz",
            "v2Checkpoint",
            "vacuumProtocolCheck",
            "inCommitTimestamp",
            "domainMetadata",
            "clustering",
            "rowTracking",
            "typeWidening",
            "typeWidening-preview",
            "variantType",
            "variantType-preview",
            "icebergCompatV1",
            "icebergCompatV2",
        )

        fun validateProtocol(protocol: DeltaProtocol) {
            if (protocol.minReaderVersion > 3) {
                throw UnsupportedDeltaProtocolException(protocol.minReaderVersion, protocol.readerFeatures)
            }
            if (protocol.minReaderVersion == 3) {
                val unsupported = protocol.readerFeatures.filterTo(LinkedHashSet()) { it !in SUPPORTED_READER_FEATURES }
                if (unsupported.isNotEmpty()) {
                    throw UnsupportedDeltaProtocolException(protocol.minReaderVersion, unsupported)
                }
            }
        }
    }
}
