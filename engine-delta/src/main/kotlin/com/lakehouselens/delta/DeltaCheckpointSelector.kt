package com.lakehouselens.delta

import com.fasterxml.jackson.databind.ObjectMapper
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.StorageEntry
import com.lakehouselens.storage.TableStorage

enum class CheckpointFormat {
    V1_SINGLE_PARQUET,
    V1_MULTIPART_PARQUET,
    V2_PARQUET,
    V2_JSON,
}

data class SelectedCheckpoint(
    val version: Long,
    val format: CheckpointFormat,
    val partPaths: List<String>,
)

data class CompactedJsonRange(
    val startVersion: Long,
    val endVersion: Long,
    val path: String,
)

data class DeltaLogDiscovery(
    val targetVersion: Long,
    val latestVersion: Long,
    val commitJsonByVersion: Map<Long, String>,
    val compactedRanges: List<CompactedJsonRange> = emptyList(),
    val crcPathByVersion: Map<Long, String>,
    val selectedCheckpoint: SelectedCheckpoint?,
    val warnings: List<String>,
)

/**
 * Discovers `_delta_log/` commits, `.crc` checksums, and selects the latest complete checkpoint
 * `<= targetVersion`. Rejects incomplete multipart checkpoints and does not trust stale `_last_checkpoint`.
 */
object DeltaCheckpointSelector {

    private val mapper = ObjectMapper()

    private val COMMIT_JSON_REGEX = Regex("""^(\d{20})\.json$""")
    private val COMPACTED_JSON_REGEX = Regex("""^(\d{20})\.(\d{20})\.compacted\.json$""")
    private val CRC_REGEX = Regex("""^(\d{20})\.crc$""")
    private val V1_SINGLE_REGEX = Regex("""^(\d{20})\.checkpoint\.parquet$""")
    private val V1_MULTI_REGEX = Regex("""^(\d{20})\.checkpoint\.(\d{10})\.(\d{10})\.parquet$""")
    private val V2_CHECKPOINT_REGEX = Regex("""^(\d{20})\.checkpoint\.[0-9a-fA-F-]{8,}\.(parquet|json)$""")

    fun discover(
        storage: TableStorage,
        requestedVersion: Long? = null,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): DeltaLogDiscovery {
        cancellation.throwIfCancelled()
        val entries = storage.list("_delta_log", cancellation)
        if (entries.isEmpty()) {
            throw IllegalStateException("No _delta_log entries found at ${storage.rootUri}")
        }

        val warnings = ArrayList<String>()
        val commits = HashMap<Long, String>()
        val compactedRanges = ArrayList<CompactedJsonRange>()
        val crcs = HashMap<Long, String>()

        val singleV1 = HashMap<Long, String>()
        val multiParts = HashMap<Long, MutableMap<Int, Pair<Int, String>>>() // version -> (partIdx -> (totalParts, path))
        val v2Checkpoints = HashMap<Long, Pair<CheckpointFormat, String>>()

        var hasLastCheckpointFile = false

        for (entry in entries) {
            if (entry.isDirectory) continue
            val name = entry.name
            if (name == "_last_checkpoint") {
                hasLastCheckpointFile = true
                continue
            }
            COMMIT_JSON_REGEX.matchEntire(name)?.let { m ->
                commits[m.groupValues[1].toLong()] = entry.path
                return@let
            }
            COMPACTED_JSON_REGEX.matchEntire(name)?.let { m ->
                compactedRanges += CompactedJsonRange(
                    startVersion = m.groupValues[1].toLong(),
                    endVersion = m.groupValues[2].toLong(),
                    path = entry.path,
                )
                return@let
            }
            CRC_REGEX.matchEntire(name)?.let { m ->
                crcs[m.groupValues[1].toLong()] = entry.path
                return@let
            }
            V1_SINGLE_REGEX.matchEntire(name)?.let { m ->
                singleV1[m.groupValues[1].toLong()] = entry.path
                return@let
            }
            V1_MULTI_REGEX.matchEntire(name)?.let { m ->
                val ver = m.groupValues[1].toLong()
                val partNum = m.groupValues[2].toInt()
                val totalParts = m.groupValues[3].toInt()
                multiParts.getOrPut(ver) { HashMap() }[partNum] = totalParts to entry.path
                return@let
            }
            V2_CHECKPOINT_REGEX.matchEntire(name)?.let { m ->
                val ver = m.groupValues[1].toLong()
                val ext = m.groupValues[2].lowercase()
                val fmt = if (ext == "parquet") CheckpointFormat.V2_PARQUET else CheckpointFormat.V2_JSON
                // Prefer Parquet V2 if both ever existed
                val prev = v2Checkpoints[ver]
                if (prev == null || fmt == CheckpointFormat.V2_PARQUET) {
                    v2Checkpoints[ver] = fmt to entry.path
                }
            }
        }

        val maxCommitVersion = maxOf(
            commits.keys.maxOrNull() ?: -1L,
            compactedRanges.maxOfOrNull { it.endVersion } ?: -1L,
        )
        val maxCheckpointVersion = maxOf(
            singleV1.keys.maxOrNull() ?: -1L,
            multiParts.keys.maxOrNull() ?: -1L,
            v2Checkpoints.keys.maxOrNull() ?: -1L,
        )
        val latestVersion = maxOf(maxCommitVersion, maxCheckpointVersion)
        require(latestVersion >= 0L) { "No valid Delta commits or checkpoints found under ${storage.rootUri}/_delta_log" }

        val targetVersion = requestedVersion?.coerceIn(0L, latestVersion) ?: latestVersion

        // Collect all COMPLETE checkpoints <= targetVersion
        val completeByVersion = HashMap<Long, SelectedCheckpoint>()

        for ((ver, pair) in v2Checkpoints) {
            if (ver <= targetVersion) {
                completeByVersion[ver] = SelectedCheckpoint(ver, pair.first, listOf(pair.second))
            }
        }
        for ((ver, path) in singleV1) {
            if (ver <= targetVersion && !completeByVersion.containsKey(ver)) {
                completeByVersion[ver] = SelectedCheckpoint(ver, CheckpointFormat.V1_SINGLE_PARQUET, listOf(path))
            }
        }
        for ((ver, partsMap) in multiParts) {
            if (ver > targetVersion) continue
            val expectedTotal = partsMap.values.firstOrNull()?.first ?: 0
            val allPresent = expectedTotal > 0 &&
                partsMap.values.all { it.first == expectedTotal } &&
                (1..expectedTotal).all { partsMap.containsKey(it) }
            if (allPresent) {
                if (!completeByVersion.containsKey(ver)) {
                    val orderedPaths = (1..expectedTotal).map { partsMap.getValue(it).second }
                    completeByVersion[ver] = SelectedCheckpoint(ver, CheckpointFormat.V1_MULTIPART_PARQUET, orderedPaths)
                }
            } else {
                warnings += "Ignored incomplete multipart checkpoint at version $ver (found ${partsMap.size} of $expectedTotal expected parts); falling back to earlier checkpoint/commits."
            }
        }

        var selected: SelectedCheckpoint? = null
        if (hasLastCheckpointFile) {
            try {
                val lastBytes = storage.readBytes("_delta_log/_last_checkpoint", cancellation)
                val node = mapper.readTree(lastBytes)
                val hintVer = node.path("version").asLong(-1L)
                if (hintVer in 0..targetVersion) {
                    val candidate = completeByVersion[hintVer]
                    if (candidate != null) {
                        selected = candidate
                    } else {
                        warnings += "_last_checkpoint pointed to version $hintVer, which is incomplete or missing; ignoring stale/incomplete hint."
                    }
                } else if (hintVer > targetVersion && requestedVersion == null) {
                    warnings += "_last_checkpoint version ($hintVer) exceeds discovered log files ($latestVersion); ignoring stale hint."
                }
            } catch (e: Exception) {
                warnings += "Failed to parse _delta_log/_last_checkpoint (${e.message}); falling back to log discovery."
            }
        }

        val bestComplete = completeByVersion.values.maxByOrNull { it.version }
        if (bestComplete != null && (selected == null || bestComplete.version > selected.version)) {
            if (selected != null && bestComplete.version > selected.version) {
                warnings += "_last_checkpoint (${selected.version}) was older than complete checkpoint ${bestComplete.version}; using ${bestComplete.version}."
            }
            selected = bestComplete
        }

        return DeltaLogDiscovery(
            targetVersion = targetVersion,
            latestVersion = latestVersion,
            commitJsonByVersion = commits,
            compactedRanges = compactedRanges.sortedWith(compareBy<CompactedJsonRange> { it.startVersion }.thenByDescending { it.endVersion }),
            crcPathByVersion = crcs,
            selectedCheckpoint = selected,
            warnings = warnings,
        )
    }
}
