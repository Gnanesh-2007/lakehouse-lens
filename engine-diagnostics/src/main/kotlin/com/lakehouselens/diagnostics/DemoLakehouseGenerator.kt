package com.lakehouselens.diagnostics

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import java.nio.file.Files
import java.nio.file.Path

/**
 * Generates a realistic, spec-valid 10-version Delta Lake demo table (`ecommerce_orders`)
 * into a local directory without Spark or Hadoop (~80 KB metadata only, < 50ms).
 *
 * Trajectory across versions `0..9`:
 * - `v0..v1`: Healthy compacted baseline (`100/100`)
 * - `v2..v3`: Micro-batch streaming ingestion creates a small-file storm & hot partition skew
 * - `v4`: `DELETE` enables Deletion Vectors (`minReaderVersion=3`, `deletionVectors` feature)
 * - `v5`: `MERGE` compounds small files + Deletion Vectors + schema evolution (`promo_channel`) -> nadir (`< 50/100`)
 * - `v6`: Partial `OPTIMIZE` compacts `2026-11-08`
 * - `v7`: Full `OPTIMIZE ZORDER BY (customer_id)` restores health (`>= 95/100`, `0` DVs)
 * - `v8`: Clean batch `WRITE` (`>= 95/100`)
 * - `v9`: Emerging streaming drift (`~70-88/100`) as the interactive landing state
 */
object DemoLakehouseGenerator {

    private const val MB = 1024L * 1024L
    private const val KB = 1024L
    private const val BASE_TIMESTAMP_MS = 1_793_491_200_000L // 2026-11-01T00:00:00Z, so commit times line up with the event_date partitions
    private val mapper = ObjectMapper()

    private data class TrackedFile(
        val path: String,
        val sizeBytes: Long,
        val eventDate: String,
        val modTimeMs: Long,
        val numRecords: Long,
        val dvId: String? = null,
        val dvCardinality: Long = 0L,
    )

    fun generate(targetDir: Path): Path {
        val deltaLogDir = targetDir.resolve("_delta_log")
        if (Files.exists(deltaLogDir)) {
            Files.walk(deltaLogDir).use { stream ->
                stream.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
        Files.createDirectories(deltaLogDir)

        val liveFiles = LinkedHashMap<String, TrackedFile>()
        var fileSeq = 0

        fun nextPath(eventDate: String, tag: String): String {
            fileSeq++
            return "event_date=$eventDate/part-${tag}-${fileSeq.toString().padStart(5, '0')}.snappy.parquet"
        }

        // Track cumulative active record/byte/file metrics for commitInfo
        fun addEntry(
            lines: MutableList<String>,
            eventDate: String,
            sizeBytes: Long,
            modTimeMs: Long,
            numRecords: Long,
            tag: String,
        ) {
            val tf = TrackedFile(
                path = nextPath(eventDate, tag),
                sizeBytes = sizeBytes,
                eventDate = eventDate,
                modTimeMs = modTimeMs,
                numRecords = numRecords,
            )
            liveFiles[tf.path] = tf
            lines += addJson(tf)
        }

        fun attachDv(
            lines: MutableList<String>,
            tf: TrackedFile,
            modTimeMs: Long,
            dvId: String,
            cardinality: Long,
        ) {
            lines += removeJson(tf, modTimeMs)
            val updated = tf.copy(dvId = dvId, dvCardinality = cardinality, modTimeMs = modTimeMs)
            liveFiles[tf.path] = updated
            lines += addJson(updated)
        }

        fun removeEntry(lines: MutableList<String>, tf: TrackedFile, modTimeMs: Long) {
            lines += removeJson(tf, modTimeMs)
            liveFiles.remove(tf.path)
        }

        val schemaV0 = buildSchemaJson(includePromoChannel = false)
        val schemaV1 = buildSchemaJson(includePromoChannel = true)

        // v0: Healthy initial load (24 clean 128-192 MB files across 2026-11-01..06)
        run {
            val ver = 0L
            val ts = BASE_TIMESTAMP_MS
            val lines = ArrayList<String>()
            lines += protocolJson(1, 2)
            lines += metaDataJson(schemaV0)
            for (d in 1..6) {
                val date = "2026-11-${d.toString().padStart(2, '0')}"
                repeat(4) { i ->
                    val sz = (128L + ((d + i) % 4) * 16L) * MB
                    addEntry(lines, date, sz, ts, 50_000L, "clean")
                }
            }
            lines += commitInfoJson(ts, "WRITE", emptyMap(), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        // v1: Clean daily append (8 clean 128-160 MB files across 2026-11-07..08)
        run {
            val ver = 1L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            for (d in 7..8) {
                val date = "2026-11-${d.toString().padStart(2, '0')}"
                repeat(4) { i ->
                    val sz = (128L + (i % 3) * 16L) * MB
                    addEntry(lines, date, sz, ts, 50_000L, "clean")
                }
            }
            lines += commitInfoJson(ts, "WRITE", emptyMap(), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        // v2: Micro-batch streaming bursts begin (+65 tiny 200-700 KB files on 2026-11-08 & 09)
        run {
            val ver = 2L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            repeat(25) { i ->
                addEntry(lines, "2026-11-08", (200L + (i % 5) * 100L) * KB, ts, 1_200L, "stream")
            }
            repeat(40) { i ->
                addEntry(lines, "2026-11-09", (220L + (i % 5) * 95L) * KB, ts, 1_200L, "stream")
            }
            lines += commitInfoJson(ts, "STREAMING UPDATE", emptyMap(), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        // v3: Hot-partition small-file storm (+180 tiny 120-600 KB files on 2026-11-09)
        run {
            val ver = 3L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            repeat(180) { i ->
                addEntry(lines, "2026-11-09", (120L + (i % 6) * 80L) * KB, ts, 1_000L, "burst")
            }
            lines += commitInfoJson(ts, "STREAMING UPDATE", emptyMap(), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        // v4: GDPR DELETE introduces Deletion Vectors (protocol v3/v7 + 22 DVs on 2026-11-08 & 09)
        run {
            val ver = 4L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            lines += protocolJson(
                minReader = 3,
                minWriter = 7,
                readerFeatures = listOf("deletionVectors"),
                writerFeatures = listOf("deletionVectors"),
            )
            val targets08 = liveFiles.values.filter { it.eventDate == "2026-11-08" && it.dvId == null }.take(8)
            val targets09 = liveFiles.values.filter { it.eventDate == "2026-11-09" && it.dvId == null }.take(14)
            var dvIdx = 0
            for (tf in targets08 + targets09) {
                dvIdx++
                attachDv(lines, tf, ts, "v4-dv-${dvIdx.toString().padStart(3, '0')}", 22_000L)
            }
            lines += commitInfoJson(ts, "DELETE", mapOf("predicate" to "[\"customer_id < 5000\"]"), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        // v5: Heavy MERGE + Schema evolution (promo_channel added) + 90 small files + 18 more DVs -> nadir (<50)
        run {
            val ver = 5L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            lines += metaDataJson(schemaV1)
            repeat(50) { i ->
                addEntry(lines, "2026-11-09", (1_200L + (i % 4) * 700L) * KB, ts, 6_000L, "merge")
            }
            repeat(40) { i ->
                addEntry(lines, "2026-11-10", (1_500L + (i % 4) * 600L) * KB, ts, 6_000L, "merge")
            }
            val dvTargets = liveFiles.values.filter {
                (it.eventDate == "2026-11-08" || it.eventDate == "2026-11-09") && it.dvId == null
            }.take(18)
            var dvIdx = 0
            for (tf in dvTargets) {
                dvIdx++
                attachDv(lines, tf, ts, "v5-dv-${dvIdx.toString().padStart(3, '0')}", 28_000L)
            }
            lines += commitInfoJson(ts, "MERGE", emptyMap(), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        // v6: Partial OPTIMIZE compacts 2026-11-08 (removes fragmented/DV files on 08, writes 4 clean 160 MB blocks)
        run {
            val ver = 6L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            val toCompact = liveFiles.values.filter {
                it.eventDate == "2026-11-08" && (it.sizeBytes < 64L * MB || it.dvId != null)
            }.toList()
            for (tf in toCompact) {
                removeEntry(lines, tf, ts)
            }
            repeat(4) {
                addEntry(lines, "2026-11-08", 160L * MB, ts, 75_000L, "opt08")
            }
            lines += commitInfoJson(ts, "OPTIMIZE", mapOf("predicate" to "[\"event_date = '2026-11-08'\"]"), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        // v7: Full OPTIMIZE ZORDER BY (customer_id) cleans remaining 09 & 10 bloat and DVs -> >= 95/100
        run {
            val ver = 7L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            val toCompact = liveFiles.values.filter {
                (it.eventDate == "2026-11-09" || it.eventDate == "2026-11-10") && (it.sizeBytes < 64L * MB || it.dvId != null)
            }.toList()
            for (tf in toCompact) {
                removeEntry(lines, tf, ts)
            }
            repeat(12) { i ->
                addEntry(lines, "2026-11-09", (180L + (i % 3) * 16L) * MB, ts, 90_000L, "zorder09")
            }
            repeat(4) { i ->
                addEntry(lines, "2026-11-10", (180L + (i % 2) * 16L) * MB, ts, 85_000L, "zorder10")
            }
            lines += commitInfoJson(
                ts,
                "OPTIMIZE",
                mapOf("predicate" to "[\"event_date IN ('2026-11-09','2026-11-10')\"]", "zOrderBy" to "[\"customer_id\"]"),
                liveFiles,
            )
            writeCommit(deltaLogDir, ver, lines)
        }

        // v8: Clean daily batch WRITE (+6 clean 150 MB files on 2026-11-11)
        run {
            val ver = 8L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            repeat(6) {
                addEntry(lines, "2026-11-11", 150L * MB, ts, 70_000L, "clean11")
            }
            lines += commitInfoJson(ts, "WRITE", emptyMap(), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        // v9: Emerging streaming drift (+32 tiny 350 KB files on 2026-11-12) -> actionable ~70-88 landing score
        run {
            val ver = 9L
            val ts = BASE_TIMESTAMP_MS + ver * 3_600_000L
            val lines = ArrayList<String>()
            repeat(32) { i ->
                addEntry(lines, "2026-11-12", (320L + (i % 4) * 30L) * KB, ts, 1_500L, "drift12")
            }
            lines += commitInfoJson(ts, "STREAMING UPDATE", emptyMap(), liveFiles)
            writeCommit(deltaLogDir, ver, lines)
        }

        return targetDir
    }

    private fun writeCommit(deltaLogDir: Path, version: Long, lines: List<String>) {
        val name = version.toString().padStart(20, '0') + ".json"
        Files.writeString(deltaLogDir.resolve(name), lines.joinToString("\n") + "\n")
    }

    private fun buildSchemaJson(includePromoChannel: Boolean): String {
        val fields = mapper.createArrayNode()
        fun addField(name: String, type: String, nullable: Boolean) {
            fields.addObject().apply {
                put("name", name)
                put("type", type)
                put("nullable", nullable)
                putObject("metadata")
            }
        }
        addField("order_id", "long", false)
        addField("customer_id", "long", false)
        addField("event_date", "string", false)
        addField("region", "string", true)
        addField("amount_usd", "double", false)
        if (includePromoChannel) {
            addField("promo_channel", "string", true)
        }
        return mapper.createObjectNode().apply {
            put("type", "struct")
            set<com.fasterxml.jackson.databind.JsonNode>("fields", fields)
        }.toString()
    }

    private fun protocolJson(
        minReader: Int,
        minWriter: Int,
        readerFeatures: List<String> = emptyList(),
        writerFeatures: List<String> = emptyList(),
    ): String {
        val root = mapper.createObjectNode()
        val p = root.putObject("protocol")
        p.put("minReaderVersion", minReader)
        p.put("minWriterVersion", minWriter)
        if (readerFeatures.isNotEmpty()) {
            val rf = p.putArray("readerFeatures")
            readerFeatures.forEach { rf.add(it) }
        }
        if (writerFeatures.isNotEmpty()) {
            val wf = p.putArray("writerFeatures")
            writerFeatures.forEach { wf.add(it) }
        }
        return root.toString()
    }

    private fun metaDataJson(schemaString: String): String {
        val root = mapper.createObjectNode()
        val m = root.putObject("metaData")
        m.put("id", "demo-ecommerce-orders-0001")
        m.put("name", "ecommerce_orders")
        m.put("description", "Built-in Lakehouse Lens 10-version demo Delta Lake table")
        m.putObject("format").apply {
            put("provider", "parquet")
            putObject("options")
        }
        m.put("schemaString", schemaString)
        m.putArray("partitionColumns").add("event_date")
        m.putObject("configuration")
        m.put("createdTime", BASE_TIMESTAMP_MS)
        return root.toString()
    }

    private fun addJson(tf: TrackedFile): String {
        val root = mapper.createObjectNode()
        val a = root.putObject("add")
        a.put("path", tf.path)
        a.putObject("partitionValues").put("event_date", tf.eventDate)
        a.put("size", tf.sizeBytes)
        a.put("modificationTime", tf.modTimeMs)
        a.put("dataChange", true)
        val statsStr = mapper.createObjectNode().put("numRecords", tf.numRecords).toString()
        a.put("stats", statsStr)
        if (tf.dvId != null) {
            a.putObject("deletionVector").apply {
                put("storageType", "u")
                put("pathOrInlineDv", tf.dvId)
                put("offset", 1)
                put("sizeInBytes", 64)
                put("cardinality", tf.dvCardinality)
            }
        }
        return root.toString()
    }

    private fun removeJson(tf: TrackedFile, delTimeMs: Long): String {
        val root = mapper.createObjectNode()
        val r = root.putObject("remove")
        r.put("path", tf.path)
        r.put("deletionTimestamp", delTimeMs)
        r.put("dataChange", true)
        r.put("extendedFileMetadata", true)
        r.putObject("partitionValues").put("event_date", tf.eventDate)
        r.put("size", tf.sizeBytes)
        if (tf.dvId != null) {
            r.putObject("deletionVector").apply {
                put("storageType", "u")
                put("pathOrInlineDv", tf.dvId)
                put("offset", 1)
                put("sizeInBytes", 64)
                put("cardinality", tf.dvCardinality)
            }
        }
        return root.toString()
    }

    private fun commitInfoJson(
        timestampMs: Long,
        operation: String,
        params: Map<String, String>,
        liveFiles: Map<String, TrackedFile>,
    ): String {
        val root = mapper.createObjectNode()
        val c = root.putObject("commitInfo")
        c.put("timestamp", timestampMs)
        c.put("operation", operation)
        val pNode: ObjectNode = c.putObject("operationParameters")
        params.forEach { (k, v) -> pNode.put(k, v) }
        val totalBytes = liveFiles.values.sumOf { it.sizeBytes }
        val totalRows = liveFiles.values.sumOf { it.numRecords }
        c.putObject("operationMetrics").apply {
            put("numFiles", liveFiles.size.toString())
            put("numOutputBytes", totalBytes.toString())
            put("numOutputRows", totalRows.toString())
        }
        return root.toString()
    }
}
