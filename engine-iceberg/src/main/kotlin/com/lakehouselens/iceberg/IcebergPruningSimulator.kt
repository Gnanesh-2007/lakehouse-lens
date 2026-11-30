package com.lakehouselens.iceberg

import com.lakehouselens.model.ComparisonOp
import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.PruningResult
import com.lakehouselens.model.SqlLiteral
import com.lakehouselens.model.WhereExpr
import com.lakehouselens.model.WherePredicateParser
import com.lakehouselens.storage.CancellationSignal
import org.apache.iceberg.Schema
import org.apache.iceberg.expressions.Expression
import org.apache.iceberg.expressions.Expressions
import org.apache.iceberg.types.Conversions
import org.apache.iceberg.types.Type
import java.math.BigDecimal
import java.util.BitSet

/**
 * Offline Apache Iceberg predicate-pruning simulator powered directly by
 * `BaseTable.newScan().filter(expr).planFiles()` — zero cluster needed.
 */
object IcebergPruningSimulator {

    fun simulate(
        context: IcebergInspectContext,
        rawWhereClause: String,
        cancellation: CancellationSignal = CancellationSignal.None,
    ): PruningResult = withContextClassLoader {
        cancellation.throwIfCancelled()
        val parsed = WherePredicateParser.parse(rawWhereClause)
        val referencedCols = WherePredicateParser.extractColumns(parsed)
        val state = context.snapshotState
        val store = state.files
        val schema = context.table.schema()

        val icebergExpr = toIcebergExpression(parsed, schema)

        val scanBuilder = if (state.currentSnapshotId >= 0L) {
            context.table.newScan().useSnapshot(state.currentSnapshotId)
        } else {
            context.table.newScan()
        }

        val io = context.table.io() as? StorageBackedFileIO
        val rebaser = io?.storage?.pathRebaser

        val matchedLocations = HashSet<String>()
        scanBuilder.filter(icebergExpr).planFiles().use { tasks ->
            for (task in tasks) {
                cancellation.throwIfCancelled()
                val rawLoc = task.file().location()
                val norm = rebaser?.toRelative(rawLoc) ?: rawLoc
                matchedLocations += norm
                matchedLocations += rawLoc
            }
        }

        val mask = BitSet(store.storedCount)
        var scannedFiles = 0L
        var scannedBytes = 0L

        for (i in 0 until store.storedCount) {
            if (store.contentTypeAt(i) != FileContentType.DATA) continue
            val path = store.pathAt(i)
            if (matchedLocations.contains(path)) {
                mask.set(i)
                scannedFiles++
                scannedBytes += store.sizes[i]
            }
        }

        val totalFiles = store.totalObservedDataFiles
        val totalBytes = store.totalObservedDataBytes
        val insights = ArrayList<String>()
        if (totalFiles > 0L) {
            val pct = (scannedFiles * 100.0) / totalFiles
            insights += "Iceberg manifest + min/max evaluator plans $scannedFiles of $totalFiles files (${String.format("%.1f%%", pct)})."
        }

        // Compute min/max bound overlap on referenced numeric/date columns for clustering advice
        for (colName in referencedCols) {
            val field = schema.findField(colName) ?: continue
            val intervals = ArrayList<Pair<BigDecimal, BigDecimal>>()
            for (bounds in context.recordedBoundsByFile.values) {
                val loBuf = bounds.lowerBounds[field.fieldId()] ?: continue
                val hiBuf = bounds.upperBounds[field.fieldId()] ?: continue
                val loNum = decodeAsBigDecimal(field.type(), loBuf) ?: continue
                val hiNum = decodeAsBigDecimal(field.type(), hiBuf) ?: continue
                intervals += loNum to hiNum
            }
            if (intervals.size >= 4) {
                val sorted = intervals.sortedBy { it.first }
                var overlaps = 0
                for (k in 0 until sorted.size - 1) {
                    if (sorted[k].second >= sorted[k + 1].first) overlaps++
                }
                val overlapRatio = overlaps.toDouble() / (sorted.size - 1)
                if (overlapRatio >= 0.65) {
                    val pct = (overlapRatio * 100).toInt()
                    insights += "Min/max bounds on '$colName' overlap across ~$pct% of files; sorting or write-distribution by '$colName' would dramatically improve data skipping."
                }
            }
        }

        PruningResult(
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

    fun toIcebergExpression(expr: WhereExpr, schema: Schema): Expression = when (expr) {
        is WhereExpr.And -> Expressions.and(toIcebergExpression(expr.left, schema), toIcebergExpression(expr.right, schema))
        is WhereExpr.Or -> Expressions.or(toIcebergExpression(expr.left, schema), toIcebergExpression(expr.right, schema))
        is WhereExpr.Not -> Expressions.not(toIcebergExpression(expr.inner, schema))
        is WhereExpr.IsNull -> if (expr.negated) Expressions.notNull<Any>(expr.column) else Expressions.isNull<Any>(expr.column)
        is WhereExpr.InList -> {
            val fieldType = schema.findField(expr.column)?.type()
            val values: Iterable<Any> = expr.values.map { convertLiteral(it, fieldType) }
            if (expr.negated) {
                Expressions.notIn<Any>(expr.column, values)
            } else {
                Expressions.`in`<Any>(expr.column, values)
            }
        }
        is WhereExpr.Comparison -> {
            val fieldType = schema.findField(expr.column)?.type()
            val v = convertLiteral(expr.literal, fieldType)
            when (expr.op) {
                ComparisonOp.EQ -> Expressions.equal(expr.column, v)
                ComparisonOp.NEQ -> Expressions.notEqual(expr.column, v)
                ComparisonOp.LT -> Expressions.lessThan(expr.column, v)
                ComparisonOp.LTE -> Expressions.lessThanOrEqual(expr.column, v)
                ComparisonOp.GT -> Expressions.greaterThan(expr.column, v)
                ComparisonOp.GTE -> Expressions.greaterThanOrEqual(expr.column, v)
            }
        }
    }

    private fun convertLiteral(literal: SqlLiteral, type: Type?): Any {
        return when (literal) {
            is SqlLiteral.BoolVal -> literal.value
            is SqlLiteral.Str -> when (type?.typeId()) {
                Type.TypeID.INTEGER -> literal.value.toIntOrNull() ?: literal.value
                Type.TypeID.LONG -> literal.value.toLongOrNull() ?: literal.value
                Type.TypeID.FLOAT -> literal.value.toFloatOrNull() ?: literal.value
                Type.TypeID.DOUBLE -> literal.value.toDoubleOrNull() ?: literal.value
                Type.TypeID.DECIMAL -> literal.value.toBigDecimalOrNull() ?: literal.value
                else -> literal.value // Iceberg Binder natively parses ISO date/timestamp/UUID strings
            }
            is SqlLiteral.IntVal -> when (type?.typeId()) {
                Type.TypeID.INTEGER -> if (literal.value in Int.MIN_VALUE..Int.MAX_VALUE) literal.value.toInt() else literal.value
                Type.TypeID.FLOAT -> literal.value.toFloat()
                Type.TypeID.DOUBLE -> literal.value.toDouble()
                Type.TypeID.DECIMAL -> BigDecimal.valueOf(literal.value)
                else -> literal.value
            }
            is SqlLiteral.DecVal -> when (type?.typeId()) {
                Type.TypeID.FLOAT -> literal.value.toFloat()
                Type.TypeID.DOUBLE -> literal.value.toDouble()
                else -> literal.value
            }
        }
    }

    private fun decodeAsBigDecimal(type: Type, buf: java.nio.ByteBuffer): BigDecimal? {
        return try {
            val v = Conversions.fromByteBuffer<Any>(type, buf.duplicate())
            when (v) {
                is Int -> BigDecimal.valueOf(v.toLong())
                is Long -> BigDecimal.valueOf(v)
                is Float -> BigDecimal.valueOf(v.toDouble())
                is Double -> BigDecimal.valueOf(v)
                is BigDecimal -> v
                else -> null
            }
        } catch (_: Exception) {
            null
        }
    }
}
