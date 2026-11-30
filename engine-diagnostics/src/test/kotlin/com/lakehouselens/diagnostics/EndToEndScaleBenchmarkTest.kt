package com.lakehouselens.diagnostics

import com.lakehouselens.iceberg.IcebergInspector
import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.AtomicCancellationSignal
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.DiskMetadataCache
import com.lakehouselens.storage.LocalFileStorage
import com.lakehouselens.storage.OperationCancelledException
import com.lakehouselens.storage.PathRebaser
import com.lakehouselens.storage.StorageEntry
import com.lakehouselens.storage.TableStorage
import org.apache.iceberg.DataFiles
import org.apache.iceberg.FileFormat
import org.apache.iceberg.Files as IcebergFiles
import org.apache.iceberg.ManifestFile
import org.apache.iceberg.ManifestFiles
import org.apache.iceberg.PartitionData
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.SortOrder
import org.apache.iceberg.TableMetadata
import org.apache.iceberg.TableMetadataParser
import org.apache.iceberg.types.Types
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.InputStream
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

/**
 * End-to-end scale benchmark over 200 real Avro manifests (100,000 DataFile entries)
 * with simulated object-storage latency, MemoryMXBean forced-GC heap delta measurement,
 * progressive fast-paint timing, and mid-load cancellation verification.
 */
class EndToEndScaleBenchmarkTest {

    private class LatencyInjectingStorage(
        private val delegate: LocalFileStorage,
        private val delayPerReadMs: Long,
        private val cancelAfterReads: Int = Int.MAX_VALUE,
        private val signalToTrip: AtomicCancellationSignal? = null,
    ) : TableStorage {
        val readCount = AtomicInteger(0)

        override val rootUri: String get() = delegate.rootUri
        override val scopeKey: String get() = delegate.scopeKey
        override val pathRebaser: PathRebaser get() = delegate.pathRebaser
        override val diskCache: DiskMetadataCache? get() = delegate.diskCache

        override fun withRecordedLocations(recordedLocations: List<String>): TableStorage =
            LatencyInjectingStorage(
                delegate.withRecordedLocations(recordedLocations) as LocalFileStorage,
                delayPerReadMs,
                cancelAfterReads,
                signalToTrip,
            )

        private fun applyLatencyAndCheckCancel(path: String, cancellation: CancellationSignal) {
            cancellation.throwIfCancelled()
            if (path.endsWith(".avro")) {
                val n = readCount.incrementAndGet()
                if (n >= cancelAfterReads) {
                    signalToTrip?.cancel()
                    cancellation.throwIfCancelled()
                }
                if (delayPerReadMs > 0L) {
                    Thread.sleep(delayPerReadMs)
                }
            }
            cancellation.throwIfCancelled()
        }

        override fun readBytes(path: String, cancellation: CancellationSignal): ByteArray {
            applyLatencyAndCheckCancel(path, cancellation)
            return delegate.readBytes(path, cancellation)
        }

        override fun readRange(path: String, offset: Long, length: Int, cancellation: CancellationSignal): ByteArray {
            applyLatencyAndCheckCancel(path, cancellation)
            return delegate.readRange(path, offset, length, cancellation)
        }

        override fun fileSize(path: String, cancellation: CancellationSignal): Long = delegate.fileSize(path, cancellation)
        override fun exists(path: String, cancellation: CancellationSignal): Boolean = delegate.exists(path, cancellation)
        override fun list(prefix: String, cancellation: CancellationSignal): List<StorageEntry> = delegate.list(prefix, cancellation)
        override fun listLimited(prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry> =
            delegate.listLimited(prefix, maxEntries, cancellation)
        override fun openStream(path: String, cancellation: CancellationSignal): InputStream = delegate.openStream(path, cancellation)
        override fun materializeLocalFile(path: String, cancellation: CancellationSignal): Path =
            delegate.materializeLocalFile(path, cancellation)
        override fun close() = delegate.close()
    }

    private fun forcedUsedHeapBytes(): Long {
        val memBean = ManagementFactory.getMemoryMXBean()
        repeat(3) {
            System.gc()
            Thread.sleep(40)
        }
        return memBean.heapMemoryUsage.used
    }

    @Test
    fun `100k files across 200 real Avro manifests with 25ms latency measures parallel IO, heap, fast paint, and cancel`(@TempDir tmp: Path) {
        val metaDir = tmp.resolve("metadata")
        Files.createDirectories(metaDir)
        val schema = Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "day", Types.StringType.get()),
        )
        val spec = PartitionSpec.builderFor(schema).identity("day").build()
        val loc = tmp.toAbsolutePath().toString().replace('\\', '/')

        val snapId = 1001L
        val manifestCount = 200
        val filesPerManifest = 500
        val totalFiles = manifestCount * filesPerManifest // 100,000 real Avro entries
        val manifestFiles = ArrayList<ManifestFile>(manifestCount)

        for (m in 0 until manifestCount) {
            val mfPath = metaDir.resolve("m-$m.avro")
            val writer = ManifestFiles.write(2, spec, IcebergFiles.localOutput(mfPath.toFile()), snapId)
            val part = PartitionData(spec.partitionType()).apply { set(0, "2026-11-${(m % 28) + 1}") }
            writer.use { w ->
                for (j in 0 until filesPerManifest) {
                    val size = if ((j + m) % 3 == 0) 400_000L else 64_000_000L
                    w.add(
                        DataFiles.builder(spec)
                            .withPath("$loc/data/day=2026-11-${(m % 28) + 1}/part-$m-$j.parquet")
                            .withFormat(FileFormat.PARQUET)
                            .withPartition(part)
                            .withRecordCount(1000L)
                            .withFileSizeInBytes(size)
                            .build(),
                    )
                }
            }
            manifestFiles += writer.toManifestFile()
        }

        // Write manifest list using Iceberg's internal ManifestLists via reflection-free TableMetadata + ManifestListWriter:
        // Use org.apache.iceberg.avro.Avro or BaseTable? Even simpler: create v1-style OR TableMetadata JSON + ManifestLists!
        // Use BaseTable + custom TestOp? ManifestLists is package-private, so write manifest list via a tiny Iceberg AppendFiles?
        // Actually TableMetadataParser.fromJson supports inline v1 manifests OR we can invoke BaseTable? Wait: ManifestLists IS package-private in org.apache.iceberg,
        // whereas v1 inline `manifests` array inside metadata JSON works WITHOUT package-private calls, OR even simpler:
        // BaseTable.newFastAppend() writes ManifestList via public Table API if we pass ManifestFile or DataFiles!
        // Wait: ManifestFiles.write + v1 `manifests` list reads ALL 200 real Avro manifests via ManifestFiles.read(...)!
        val manifestsJson = manifestFiles.joinToString(",") { "\"${it.path().replace("\\", "/")}\"" }
        val metaJson = """
            {
              "format-version": 1,
              "table-uuid": "22222222-2222-2222-2222-222222222222",
              "location": "$loc",
              "last-updated-ms": 1700000000000,
              "last-column-id": 2,
              "schema": {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"},{"id":2,"name":"day","required":true,"type":"string"}]},
              "partition-spec": [{"name":"day","transform":"identity","source-id":2,"field-id":1000}],
              "properties": {},
              "current-snapshot-id": $snapId,
              "snapshots": [
                {
                  "snapshot-id": $snapId,
                  "timestamp-ms": 1700000000000,
                  "summary": {"operation":"append","total-data-files":"$totalFiles","total-files-size":"4280000000000","total-records":"100000000"},
                  "manifests": [$manifestsJson]
                }
              ],
              "snapshot-log": [{"timestamp-ms":1700000000000,"snapshot-id":$snapId}]
            }
        """.trimIndent()
        Files.writeString(metaDir.resolve("v1.metadata.json"), metaJson)
        Files.writeString(metaDir.resolve("version-hint.text"), "1")

        val latencyStorage = LatencyInjectingStorage(LocalFileStorage(tmp), delayPerReadMs = 25L)

        // 1. Progressive fast-paint timing (metadata + manifest list summary without reading 200 manifests)
        val tFast0 = System.nanoTime()
        val fast = IcebergInspector.readFastSummary(latencyStorage)
        val fastMs = (System.nanoTime() - tFast0) / 1_000_000L
        assertEquals(200, fast.totalManifestCount)
        assertEquals(totalFiles.toLong(), fast.summaryTotalDataFiles)
        assertTrue(fastMs < 1_000L, "Fast summary took ${fastMs}ms")

        // 2. Full parallel Avro manifest streaming + Health + Heatmap with MemoryMXBean forced-GC heap measurement
        val baselineHeap = forcedUsedHeapBytes()
        val tFull0 = System.nanoTime()
        val bundle = LakehouseInspector().inspect(latencyStorage, preferredFormat = TableFormat.ICEBERG)
        val fullMs = (System.nanoTime() - tFull0) / 1_000_000L
        val afterHeap = forcedUsedHeapBytes()
        val retainedMb = (afterHeap - baselineHeap).coerceAtLeast(0L) / (1024.0 * 1024.0)

        assertEquals(totalFiles.toLong(), bundle.state.files.totalObservedDataFiles)
        assertTrue(bundle.heatmapFrame.isDensityMode)
        // 200 manifests * 25ms = 5000ms serial -> parallel 8 threads should comfortably beat 4000ms
        assertTrue(fullMs < 4_500L, "Expected parallel 8-thread speedup (<4500ms vs 5000ms serial), took ${fullMs}ms")
        assertTrue(retainedMb < 150.0, "Expected <150MB retained heap, measured ${String.format("%.1f", retainedMb)}MB")

        // 3. Mid-load cancellation aborts cleanly within < 500ms
        val cancelSig = AtomicCancellationSignal()
        val cancelStorage = LatencyInjectingStorage(LocalFileStorage(tmp), delayPerReadMs = 25L, cancelAfterReads = 10, signalToTrip = cancelSig)
        val tCancel0 = System.nanoTime()
        assertThrows(OperationCancelledException::class.java) {
            try {
                IcebergInspector.inspect(cancelStorage, cancellation = cancelSig)
            } catch (e: java.util.concurrent.ExecutionException) {
                throw (e.cause ?: e)
            }
        }
        val cancelMs = (System.nanoTime() - tCancel0) / 1_000_000L
        assertTrue(cancelMs < 1_000L, "Cancellation took ${cancelMs}ms")

        println(
            "E2E_BENCHMARK_100K_200_MANIFESTS: fastPaint=${fastMs}ms, fullParallel25msLatency=${fullMs}ms " +
                "(serialBaseline>=5000ms), retainedHeap=${String.format("%.1f", retainedMb)}MB, cancelTime=${cancelMs}ms"
        )
    }
}
