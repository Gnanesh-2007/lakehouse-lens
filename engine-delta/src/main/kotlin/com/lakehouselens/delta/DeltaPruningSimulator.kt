package com.lakehouselens.delta

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.lakehouselens.model.ComparisonOp
import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.PruningResult
import com.lakehouselens.model.SqlLiteral
import com.lakehouselens.model.WhereExpr
import com.lakehouselens.model.WherePredicateParser
import java.math.BigDecimal
import java.util.BitSet

/**
 * Offline Delta Lake data-skipping simulator over logical-mapped `partitionValues`
 * and `add.stats` (`minValues`, `maxValues`, `nullCount`, `numRecords`).
 */
object DeltaPruningSimulator {

    private val mapper = ObjectMapper()

    fun simulate(
        context: DeltaReplayContext,
        rawWhereClause: String,
    ): PruningResult {
        val expr = WherePredicateParser.parse(rawWhereClause)
        val referencedCols = WherePredicateParser.extractColumns(expr)
        val store = context.snapshotState.files
        val mapping = context.columnMapping

        val totalFiles = store.totalObservedDataFiles
        val totalBytes = store.totalObservedDataBytes
        val mask = BitSet(store.storedCount)

        var scannedFiles = 0L
        var scannedBytes = 0L

        val statsCache = HashMap<String, JsonNode?>()
        val filesByPath = HashMap<String, DeltaAddFile>(context.activeFiles.size)
        for (add in context.activeFiles.values) {
            filesByPath[add.decodedPath] = add
        }

        val overlapTrackers = referencedCols.associateWith { mutableListOf<Pair<BigDecimal, BigDecimal>>() }
        var hasStatsOnAnyFile = false

        for (i in 0 until store.storedCount) {
            if (store.contentTypeAt(i) != FileContentType.DATA) continue
            val path = store.pathAt(i)
            val add = filesByPath[path]
            val kept = if (add == null) {
                true
            } else {
                val statsRoot = add.statsJson?.let { raw ->
                    statsCache.getOrPut(raw) {
                        try {
                            mapper.readTree(raw)
                        } catch (_: Exception) {
                            null
                        }
                    }
                }
                if (statsRoot != null) {
                    hasStatsOnAnyFile = true
                    recordNumericIntervals(statsRoot, referencedCols, mapping, overlapTrackers)
                }
                mightMatch(expr, add, statsRoot, mapping)
            }
            if (kept) {
                mask.set(i)
                scannedFiles++
                scannedBytes += store.sizes[i]
            }
        }

        val insights = ArrayList<String>()
        if (totalFiles > 0L) {
            val pctFiles = (scannedFiles * 100.0) / totalFiles
            insights += "Delta offline pruning estimates $scannedFiles of $totalFiles files scanned (${String.format("%.1f%%", pctFiles)})."
        }
        if (!hasStatsOnAnyFile) {
            insights += "No JSON column stats (`add.stats`) were parsed; only partition pruning was applied."
        }
        for ((col, intervals) in overlapTrackers) {
            if (intervals.size >= 4) {
                val overlapRatio = computeIntervalOverlapRatio(intervals)
                if (overlapRatio >= 0.65) {
                    val pctOverlap = (overlapRatio * 100).toInt()
                    insights += "Min/max bounds on '$col' overlap across ~$pctOverlap% of files; clustering or Z-ordering by '$col' could substantially improve data skipping."
                }
            }
        }

        return PruningResult(
            predicateRaw = rawWhereClause,
            totalFiles = totalFiles,
            scannedFiles = scannedFiles,
            skippedFiles = (totalFiles - scannedFiles).coerceAtLeast(0L),
            totalBytes = totalBytes,
            scannedBytes = scannedBytes,
            scannedMask = mask,
            insights = insights,
            isEstimate = false,
        )
    }

    private fun mightMatch(
        expr: WhereExpr,
        add: DeltaAddFile,
        statsRoot: JsonNode?,
        mapping: DeltaColumnMapping,
    ): Boolean {
        return when (expr) {
            is WhereExpr.And -> mightMatch(expr.left, add, statsRoot, mapping) &&
                mightMatch(expr.right, add, statsRoot, mapping)
            is WhereExpr.Or -> mightMatch(expr.left, add, statsRoot, mapping) ||
                mightMatch(expr.right, add, statsRoot, mapping)
            is WhereExpr.Not -> true // Conservative under 3-valued / range-bound stats negation
            is WhereExpr.Comparison -> evalComparison(expr.column, expr.op, expr.literal, add, statsRoot, mapping)
            is WhereExpr.InList -> {
                if (expr.negated) {
                    true
                } else {
                    expr.values.any { v -> evalComparison(expr.column, ComparisonOp.EQ, v, add, statsRoot, mapping) }
                }
            }
            is WhereExpr.IsNull -> evalIsNull(expr.column, expr.negated, add, statsRoot, mapping)
        }
    }

    private fun evalIsNull(
        logicalCol: String,
        negated: Boolean,
        add: DeltaAddFile,
        statsRoot: JsonNode?,
        mapping: DeltaColumnMapping,
    ): Boolean {
        val partVal = lookupPartitionValue(logicalCol, add, mapping)
        if (partVal != null) {
            return if (negated) partVal.foundNonNull else !partVal.foundNonNull
        }
        if (statsRoot == null) return true
        val numRecords = statsRoot.path("numRecords").asLong(-1L)
        val nullCount = lookupStatNode(statsRoot.path("nullCount"), logicalCol, mapping)?.asLong(-1L) ?: -1L
        if (nullCount < 0L) return true
        return if (!negated) {
            nullCount > 0L
        } else {
            numRecords < 0L || nullCount < numRecords
        }
    }

    private fun evalComparison(
        logicalCol: String,
        op: ComparisonOp,
        literal: SqlLiteral,
        add: DeltaAddFile,
        statsRoot: JsonNode?,
        mapping: DeltaColumnMapping,
    ): Boolean {
        val partLookup = lookupPartitionValue(logicalCol, add, mapping)
        if (partLookup != null) {
            if (!partLookup.foundNonNull) {
                return false // SQL comparison against NULL yields UNKNOWN (false in WHERE)
            }
            val cmp = compareStringWithLiteral(partLookup.value!!, literal) ?: return true
            return matchesOp(cmp, op)
        }

        if (statsRoot == null) return true
        val minNode = lookupStatNode(statsRoot.path("minValues"), logicalCol, mapping)
        val maxNode = lookupStatNode(statsRoot.path("maxValues"), logicalCol, mapping)
        if (minNode == null || maxNode == null || minNode.isNull || maxNode.isNull) return true

        val cmpMin = compareJsonWithLiteral(minNode, literal)
        val cmpMax = compareJsonWithLiteral(maxNode, literal)
        if (cmpMin == null || cmpMax == null) return true

        return when (op) {
            ComparisonOp.EQ -> cmpMin <= 0 && cmpMax >= 0 // min <= val <= max
            ComparisonOp.NEQ -> !(cmpMin == 0 && cmpMax == 0) // skip only if min == max == val
            ComparisonOp.LT -> cmpMin < 0 // min < val
            ComparisonOp.LTE -> cmpMin <= 0 // min <= val
            ComparisonOp.GT -> cmpMax > 0 // max > val
            ComparisonOp.GTE -> cmpMax >= 0 // max >= val
        }
    }

    private data class PartitionValueLookup(val foundNonNull: Boolean, val value: String?)

    private fun lookupPartitionValue(
        logicalCol: String,
        add: DeltaAddFile,
        mapping: DeltaColumnMapping,
    ): PartitionValueLookup? {
        val physicalCol = mapping.toPhysicalTopLevel(logicalCol)
        val key = when {
            add.partitionValues.containsKey(physicalCol) -> physicalCol
            add.partitionValues.containsKey(logicalCol) -> logicalCol
            else -> return null
        }
        val raw = add.partitionValues[key]
        return if (raw == null) PartitionValueLookup(false, null) else PartitionValueLookup(true, raw)
    }

    private fun lookupStatNode(
        rootStat: JsonNode,
        logicalPath: String,
        mapping: DeltaColumnMapping,
    ): JsonNode? {
        if (!rootStat.isObject) return null
        val segments = logicalPath.split('.')
        var curr: JsonNode = rootStat
        var accLogical = ""
        for (seg in segments) {
            accLogical = if (accLogical.isEmpty()) seg else "$accLogical.$seg"
            val physSeg = mapping.toPhysicalTopLevel(seg)
            curr = when {
                curr.has(physSeg) -> curr.get(physSeg)
                curr.has(seg) -> curr.get(seg)
                else -> return null
            }
        }
        return curr
    }

    private fun matchesOp(cmp: Int, op: ComparisonOp): Boolean = when (op) {
        ComparisonOp.EQ -> cmp == 0
        ComparisonOp.NEQ -> cmp != 0
        ComparisonOp.LT -> cmp < 0
        ComparisonOp.LTE -> cmp <= 0
        ComparisonOp.GT -> cmp > 0
        ComparisonOp.GTE -> cmp >= 0
    }

    private fun compareJsonWithLiteral(node: JsonNode, literal: SqlLiteral): Int? {
        return when {
            node.isNumber -> {
                val nVal = node.decimalValue()
                when (literal) {
                    is SqlLiteral.IntVal -> nVal.compareTo(BigDecimal.valueOf(literal.value))
                    is SqlLiteral.DecVal -> nVal.compareTo(literal.value)
                    is SqlLiteral.Str -> literal.value.toBigDecimalOrNull()?.let { nVal.compareTo(it) }
                    is SqlLiteral.BoolVal -> null
                }
            }
            node.isBoolean -> {
                val bVal = node.asBoolean()
                if (literal is SqlLiteral.BoolVal) bVal.compareTo(literal.value) else null
            }
            node.isTextual -> compareStringWithLiteral(node.asText(), literal)
            else -> null
        }
    }

    private fun compareStringWithLiteral(str: String, literal: SqlLiteral): Int? {
        return when (literal) {
            is SqlLiteral.Str -> str.compareTo(literal.value)
            is SqlLiteral.IntVal -> str.toBigDecimalOrNull()?.compareTo(BigDecimal.valueOf(literal.value))
            is SqlLiteral.DecVal -> str.toBigDecimalOrNull()?.compareTo(literal.value)
            is SqlLiteral.BoolVal -> str.toBooleanStrictOrNull()?.compareTo(literal.value)
        }
    }

    private fun recordNumericIntervals(
        statsRoot: JsonNode,
        cols: Set<String>,
        mapping: DeltaColumnMapping,
        trackers: Map<String, MutableList<Pair<BigDecimal, BigDecimal>>>,
    ) {
        for (col in cols) {
            val minN = lookupStatNode(statsRoot.path("minValues"), col, mapping)
            val maxN = lookupStatNode(statsRoot.path("maxValues"), col, mapping)
            if (minN != null && maxN != null && minN.isNumber && maxN.isNumber) {
                trackers[col]?.add(minN.decimalValue() to maxN.decimalValue())
            }
        }
    }

    private fun computeIntervalOverlapRatio(intervals: List<Pair<BigDecimal, BigDecimal>>): Double {
        if (intervals.size < 2) return 0.0
        val sorted = intervals.sortedBy { it.first }
        var overlappingPairs = 0
        for (i in 0 until sorted.size - 1) {
            if (sorted[i].second >= sorted[i + 1].first) {
                overlappingPairs++
            }
        }
        return overlappingPairs.toDouble() / (sorted.size - 1)
    }
}
