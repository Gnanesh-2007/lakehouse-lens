package com.lakehouselens.model

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class CoreModelTest {

    @Test
    fun `file columnar store separates evolved partition specs and tracks streaming aggregates past cap`() {
        val builder = FileColumnarStoreBuilder(maxExactFiles = 3)
        // Spec 0 and Spec 1 share identical display strings but MUST NOT merge!
        builder.append("data/p1/a.parquet", 500_000L, 100L, specId = 0, partitionDisplay = "day=2026-11-01")
        builder.append("data/p2/b.parquet", 2_000_000L, 200L, specId = 1, partitionDisplay = "day=2026-11-01")
        builder.append("data/p3/c.parquet", 100_000_000L, 1000L, specId = 1, partitionDisplay = "day=2026-11-01")
        // 4th file pushes builder past maxExactFiles = 3 into sampled mode
        builder.append("data/p4/d.parquet", 300_000_000L, 3000L, specId = 1, partitionDisplay = "day=2026-11-01")
        builder.append("data/p4/del.parquet", 50_000L, 5L, specId = 1, partitionDisplay = "day=2026-11-01", contentType = FileContentType.POS_DELETE)

        val store = builder.build()
        assertTrue(store.sampled)
        assertEquals(3, store.storedCount)
        assertEquals(5L, store.totalObservedFiles)
        assertEquals(4L, store.totalObservedDataFiles)
        assertEquals(1L, store.totalObservedPosDeleteFiles)
        assertEquals(402_500_000L, store.totalObservedDataBytes)
        // Table rows = DATA files only; the position-delete file's own count (5) is deleted rows.
        assertEquals(4300L, store.totalObservedRecords)
        assertTrue(store.recordsComplete)
        assertEquals(4300L, store.knownRecordsOrNull)

        // Two distinct PartitionKeys for specId 0 vs specId 1
        assertEquals(2, store.streamingAggregates.partitionStats.size)
        val spec0Stats = store.streamingAggregates.partitionStats.first { it.partition.specId == 0 }
        val spec1Stats = store.streamingAggregates.partitionStats.first { it.partition.specId == 1 }
        assertEquals(1L, spec0Stats.dataFileCount)
        assertEquals(3L, spec1Stats.dataFileCount)
    }

    @Test
    fun `record total is only reported when every data file has a known row count`() {
        val builder = FileColumnarStoreBuilder(maxExactFiles = 10)
        builder.append("data/a.parquet", 1_000_000L, 100L)
        builder.append("data/b.parquet", 1_000_000L) // row count not in metadata (-1)
        builder.append("data/c.parquet", 1_000_000L, 0L) // an empty file is a KNOWN count of 0

        val partial = builder.build()
        assertEquals(100L, partial.totalObservedRecords) // partial sum, not a table total
        assertEquals(2L, partial.dataFilesWithKnownRecords)
        assertFalse(partial.recordsComplete)
        assertEquals(null, partial.knownRecordsOrNull)

        val complete = FileColumnarStoreBuilder(maxExactFiles = 10).apply {
            append("data/a.parquet", 1_000_000L, 100L)
            append("data/c.parquet", 1_000_000L, 0L)
        }.build()
        assertTrue(complete.recordsComplete)
        assertEquals(100L, complete.knownRecordsOrNull)

        // An empty table has an exact total of zero rows.
        assertEquals(0L, FileColumnarStore.empty().knownRecordsOrNull)
    }

    @Test
    fun `where predicate parser handles NOT, comparisons, and quoted identifiers`() {
        val expr = WherePredicateParser.parse(
            "`user.id` >= 100 AND amount < 99.95 AND status NOT IN ('cancelled', 'failed') AND active = true",
        )
        assertFalse(WherePredicateParser.extractColumns(expr).isEmpty())
        assertEquals(setOf("user.id", "amount", "status", "active"), WherePredicateParser.extractColumns(expr))
    }
}
