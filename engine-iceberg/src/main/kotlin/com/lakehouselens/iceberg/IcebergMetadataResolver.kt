package com.lakehouselens.iceberg

import com.lakehouselens.model.ResolutionMethod
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.StorageAccessDeniedException
import com.lakehouselens.storage.TableStorage

data class ResolvedIcebergMetadata(
    val metadataPath: String,
    val method: ResolutionMethod,
    val warnings: List<String>,
)

/**
 * Resolves an Iceberg table's active `metadata.json(.gz)` entry point without requiring
 * a live catalog connection, explicitly labeling listing-based and hint-based resolutions.
 */
object IcebergMetadataResolver {

    private val V_METADATA_REGEX = Regex("""^v(\d+)\.(?:gz\.)?metadata\.json(?:\.gz)?$""")
    private val UUID_METADATA_REGEX = Regex("""^(\d+)-[^/]+\.metadata\.json(\.gz)?$""")

    fun resolve(
        storage: TableStorage,
        explicitMetadataPath: String? = null,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): ResolvedIcebergMetadata {
        cancellation.throwIfCancelled()

        if (!explicitMetadataPath.isNullOrBlank()) {
            val normalized = storage.pathRebaser.toRelative(explicitMetadataPath)
            if (!storage.exists(normalized, cancellation)) {
                throw IllegalArgumentException("Explicit Iceberg metadata file not found: $explicitMetadataPath")
            }
            return ResolvedIcebergMetadata(
                metadataPath = normalized,
                method = ResolutionMethod.EXPLICIT_METADATA,
                warnings = emptyList(),
            )
        }

        val warnings = ArrayList<String>()

        fun safeExists(path: String): Boolean = try {
            storage.exists(path, cancellation)
        } catch (_: StorageAccessDeniedException) {
            warnings += "Access denied probing optional Iceberg hint ($path); falling back to metadata/ listing."
            false
        }

        if (safeExists("metadata/version-hint.text")) {
            val hintText = storage.readBytes("metadata/version-hint.text", cancellation)
                .toString(Charsets.UTF_8)
                .trim()
            val version = hintText.toLongOrNull()
            if (version != null) {
                val candidates = listOf(
                    "metadata/v$version.metadata.json",
                    "metadata/v$version.metadata.json.gz",
                    "metadata/v$version.gz.metadata.json",
                )
                for (candidate in candidates) {
                    if (safeExists(candidate)) {
                        warnings += "Resolved via metadata/version-hint.text (v$version); on catalog-managed tables this hint can be absent or stale."
                        return ResolvedIcebergMetadata(
                            metadataPath = candidate,
                            method = ResolutionMethod.VERSION_HINT,
                            warnings = warnings,
                        )
                    }
                }
            }
            warnings += "metadata/version-hint.text was present ('$hintText') but matching metadata file was missing; falling back to directory listing."
        }

        val entries = storage.list("metadata", cancellation)
        val parsedCandidates = entries.mapNotNull { entry ->
            if (entry.isDirectory) return@mapNotNull null
            val vMatch = V_METADATA_REGEX.matchEntire(entry.name)
            if (vMatch != null) {
                return@mapNotNull Candidate(
                    version = vMatch.groupValues[1].toLong(),
                    path = entry.path,
                    name = entry.name,
                )
            }
            val uuidMatch = UUID_METADATA_REGEX.matchEntire(entry.name)
            if (uuidMatch != null) {
                return@mapNotNull Candidate(
                    version = uuidMatch.groupValues[1].toLong(),
                    path = entry.path,
                    name = entry.name,
                )
            }
            null
        }

        val best = parsedCandidates.maxWithOrNull(compareBy<Candidate> { it.version }.thenBy { it.name })
            ?: throw IllegalStateException("No Iceberg *.metadata.json(.gz) files found under ${storage.rootUri}/metadata")

        warnings += "Resolved via storage listing (${best.name}); without a catalog connection this may not match the catalog-current snapshot."

        return ResolvedIcebergMetadata(
            metadataPath = best.path,
            method = ResolutionMethod.HIGHEST_METADATA_LISTING,
            warnings = warnings,
        )
    }

    private data class Candidate(
        val version: Long,
        val path: String,
        val name: String,
    )
}
