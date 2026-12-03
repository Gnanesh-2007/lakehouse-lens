package com.lakehouselens.storage

import java.net.URI
import java.nio.file.Path

/**
 * Resolves and rebases baked-in Iceberg/Delta table paths (such as `s3a://`, `s3n://`,
 * `gs://`, `abfs://`, or Windows `file:/C:/...` URIs) onto the opened table root.
 */
class PathRebaser(
    val openedRoot: String,
    recordedTableLocations: List<String> = emptyList(),
) {
    private val normalizedRoot: String = normalizeUriOrPath(openedRoot).trimEnd('/')
    private val recordedPrefixes: List<String> = recordedTableLocations
        .flatMap { expandSchemeAliases(normalizeUriOrPath(it).trimEnd('/')) }
        .distinct()
        .sortedByDescending { it.length }

    fun withAdditionalLocations(extraLocations: List<String>): PathRebaser {
        if (extraLocations.isEmpty()) return this
        val combined = (recordedPrefixes + extraLocations).distinct()
        return PathRebaser(openedRoot, combined)
    }

    /**
     * Converts a relative or baked-in absolute location into a clean path relative to [openedRoot]
     * whenever possible; returns the normalized path otherwise.
     */
    fun toRelative(path: String): String {
        val norm = normalizeUriOrPath(path)
        if (!looksAbsolute(norm)) {
            return relativeToTableRoot(norm.trimStart('/'))
        }

        for (rootVariant in expandSchemeAliases(normalizedRoot)) {
            if (norm == rootVariant) return ""
            if (norm.startsWith("$rootVariant/")) {
                return norm.substring(rootVariant.length + 1)
            }
        }

        for (recorded in recordedPrefixes) {
            if (norm == recorded) return ""
            if (norm.startsWith("$recorded/")) {
                return norm.substring(recorded.length + 1)
            }
        }

        // Heuristic fallback for copied tables when exact recorded root differs:
        // anchor on standard lakehouse directories if present.
        for (anchor in LAKEHOUSE_ANCHORS) {
            val idx = norm.indexOf(anchor)
            if (idx >= 0) {
                return norm.substring(idx + 1)
            }
        }

        return norm
    }

    /**
     * Some writers (for example a PyIceberg catalog opened with a relative warehouse folder) record
     * locations relative to the writer's working directory, such as `data/db/tbl/metadata/snap-1.avro`.
     * Strip a recorded relative table location, or anchor on `metadata/`, so they resolve under the opened root.
     */
    private fun relativeToTableRoot(rel: String): String {
        for (recorded in recordedPrefixes) {
            if (looksAbsolute(recorded)) continue
            val prefix = recorded.trim('/')
            if (prefix.isEmpty()) continue
            if (rel == prefix) return ""
            if (rel.startsWith("$prefix/")) return rel.substring(prefix.length + 1)
        }
        val idx = rel.indexOf("/metadata/")
        return if (idx > 0) rel.substring(idx + 1) else rel
    }

    /**
     * Resolves a relative or baked-in absolute location against [openedRoot].
     */
    fun resolveUnderRoot(path: String): String {
        val trimmed = path.trim()
        if (trimmed.isEmpty()) return normalizedRoot
        val rel = toRelative(trimmed)
        return if (!looksAbsolute(rel)) {
            if (rel.isEmpty()) normalizedRoot else "$normalizedRoot/$rel"
        } else {
            rel
        }
    }

    companion object {
        private val LAKEHOUSE_ANCHORS = listOf("/metadata/", "/_delta_log/", "/data/")

        fun normalizeUriOrPath(raw: String): String {
            var s = raw.trim().replace('\\', '/')
            // Normalize Windows file:/C:/... or file:///C:/... consistently to file:///C:/...
            if (s.startsWith("file:/") && !s.startsWith("file:///")) {
                s = "file:///" + s.removePrefix("file:/").trimStart('/')
            } else if (s.length >= 2 && s[1] == ':' && s[0].isLetter()) {
                // Local Windows path C:/foo -> file:///C:/foo for uniform URI matching
                s = "file:///$s"
            }
            // Collapse accidental double slashes after scheme authority
            val schemeIdx = s.indexOf("://")
            if (schemeIdx >= 0) {
                val schemePrefix = s.substring(0, schemeIdx + 3)
                var rest = s.substring(schemeIdx + 3)
                while (rest.contains("//")) {
                    rest = rest.replace("//", "/")
                }
                if (schemePrefix.equals("file://", ignoreCase = true) && rest.startsWith("/")) {
                    return "file://$rest"
                }
                return schemePrefix + rest
            }
            while (s.contains("//")) {
                s = s.replace("//", "/")
            }
            return s
        }

        fun toLocalPathOrNull(uriOrPath: String): Path? {
            val raw = uriOrPath.trim()
            if (raw.isEmpty()) return null
            return try {
                if (raw.startsWith("file:", ignoreCase = true)) {
                    val fixed = if (!raw.startsWith("file:///")) {
                        "file:///" + raw.removePrefix("file:").trimStart('/')
                    } else {
                        raw
                    }
                    Path.of(URI.create(fixed.replace(" ", "%20")))
                } else if (!raw.contains("://")) {
                    Path.of(raw)
                } else {
                    null
                }
            } catch (_: Exception) {
                null
            }
        }

        private fun looksAbsolute(normalized: String): Boolean =
            normalized.contains("://") || normalized.startsWith("/")

        private fun expandSchemeAliases(normalized: String): List<String> {
            val variants = linkedSetOf(normalized)
            when {
                normalized.startsWith("s3a://") -> {
                    val rest = normalized.removePrefix("s3a://")
                    variants += "s3://$rest"
                    variants += "s3n://$rest"
                }
                normalized.startsWith("s3n://") -> {
                    val rest = normalized.removePrefix("s3n://")
                    variants += "s3://$rest"
                    variants += "s3a://$rest"
                }
                normalized.startsWith("s3://") -> {
                    val rest = normalized.removePrefix("s3://")
                    variants += "s3a://$rest"
                    variants += "s3n://$rest"
                }
                normalized.startsWith("file:///") -> {
                    val rest = normalized.removePrefix("file:///")
                    variants += "file:/$rest"
                    if (rest.length >= 2 && rest[1] == ':') {
                        // Case-insensitive Windows drive letter variants
                        variants += "file:///${rest[0].lowercaseChar()}${rest.substring(1)}"
                        variants += "file:///${rest[0].uppercaseChar()}${rest.substring(1)}"
                        variants += "file:/${rest[0].lowercaseChar()}${rest.substring(1)}"
                        variants += "file:/${rest[0].uppercaseChar()}${rest.substring(1)}"
                    }
                }
            }
            return variants.toList()
        }
    }
}
