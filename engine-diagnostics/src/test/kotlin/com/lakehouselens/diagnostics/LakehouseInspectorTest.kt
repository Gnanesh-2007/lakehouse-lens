package com.lakehouselens.diagnostics

import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.LocalFileStorage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

class LakehouseInspectorTest {

    @Test
    fun `detects UniForm table and allows switching format and simulating pruning`(@TempDir tmp: Path) {
        // Create minimal Delta log + Iceberg marker (UniForm style)
        Files.createDirectories(tmp.resolve("_delta_log"))
        Files.createDirectories(tmp.resolve("metadata"))
        Files.writeString(tmp.resolve("metadata/version-hint.text"), "1")
        Files.writeString(
            tmp.resolve("metadata/v1.metadata.json"),
            """
            {
              "format-version": 2,
              "table-uuid": "11111111-1111-1111-1111-111111111111",
              "location": "${tmp.toAbsolutePath().toString().replace("\\", "/")}",
              "last-sequence-number": 0,
              "last-updated-ms": 1700000000000,
              "last-column-id": 2,
              "current-schema-id": 0,
              "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"},{"id":2,"name":"day","required":true,"type":"string"}]}],
              "default-spec-id": 0,
              "partition-specs": [{"spec-id":0,"fields":[{"name":"day","transform":"identity","source-id":2,"field-id":1000}]}],
              "last-partition-id": 1000,
              "default-sort-order-id": 0,
              "sort-orders": [{"order-id":0,"fields":[]}],
              "properties": {},
              "snapshots": [],
              "snapshot-log": [],
              "metadata-log": []
            }
            """.trimIndent(),
        )
        Files.writeString(
            tmp.resolve("_delta_log/00000000000000000000.json"),
            """
            {"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
            {"metaData":{"id":"d1","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}},{\"name\":\"day\",\"type\":\"string\",\"nullable\":false,\"metadata\":{}}]}","partitionColumns":["day"],"configuration":{}}}
            {"add":{"path":"day=2026-11-01/a.parquet","partitionValues":{"day":"2026-11-01"},"size":100000,"modificationTime":1700000000000,"dataChange":true,"stats":"{\"numRecords\":50,\"minValues\":{\"id\":1},\"maxValues\":{\"id\":10}}"}}
            {"add":{"path":"day=2026-11-02/b.parquet","partitionValues":{"day":"2026-11-02"},"size":200000,"modificationTime":1700000000000,"dataChange":true,"stats":"{\"numRecords\":60,\"minValues\":{\"id\":20},\"maxValues\":{\"id\":30}}"}}
            {"commitInfo":{"timestamp":1700000000000,"operation":"WRITE"}}
            """.trimIndent(),
        )

        val inspector = LakehouseInspector()
        val storage = LocalFileStorage(tmp)

        val deltaBundle = inspector.inspect(storage, preferredFormat = TableFormat.DELTA, includeDeltaStatsForPruning = true)
        assertEquals(TableFormat.DELTA, deltaBundle.state.format)
        assertTrue(deltaBundle.state.warnings.any { it.contains("UniForm", ignoreCase = true) })
        assertEquals(2L, deltaBundle.state.files.totalObservedDataFiles)

        val prune = inspector.simulatePruning(deltaBundle, "WHERE day = '2026-11-01' AND id = 5")
        assertEquals(1L, prune.scannedFiles)
        assertEquals(1L, prune.skippedFiles)

        val icebergBundle = inspector.inspect(storage, preferredFormat = TableFormat.ICEBERG)
        assertEquals(TableFormat.ICEBERG, icebergBundle.state.format)
        assertTrue(icebergBundle.state.warnings.any { it.contains("UniForm", ignoreCase = true) })
    }
}
