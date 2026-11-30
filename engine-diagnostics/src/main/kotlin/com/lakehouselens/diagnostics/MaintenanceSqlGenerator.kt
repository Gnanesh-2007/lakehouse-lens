package com.lakehouselens.diagnostics

import com.lakehouselens.model.HealthReport
import com.lakehouselens.model.SizeBucket
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableSnapshotState

enum class SqlEngineTarget {
    SPARK_SQL,
    TRINO,
    DUCKDB,
}

data class MaintenancePlan(
    val engine: SqlEngineTarget,
    val title: String,
    val sql: String,
    val isDryRun: Boolean,
    val warnings: List<String>,
)

/**
 * Generates diagnosis-parameterized maintenance SQL grounded in the table's actual
 * small-file distribution, worst partitions, and snapshot count.
 *
 * Strictly enforces safe defaults: NEVER emits `RETAIN 0 HOURS`, always provides
 * dry-run / preview commands, and prints operational safety warnings.
 */
object MaintenanceSqlGenerator {

    private const val SAFE_RETENTION_HOURS = 168 // 7 days
    private const val TARGET_FILE_BYTES = 268_435_456L // 256 MB

    fun generate(
        state: TableSnapshotState,
        report: HealthReport,
        tableIdentifier: String = state.tableId.ifBlank { "catalog.db.my_table" },
        engine: SqlEngineTarget = SqlEngineTarget.SPARK_SQL,
    ): List<MaintenancePlan> {
        return when (state.format) {
            TableFormat.ICEBERG -> generateIcebergPlans(state, report, tableIdentifier, engine)
            TableFormat.DELTA -> generateDeltaPlans(state, report, tableIdentifier, engine)
        }
    }

    private fun generateIcebergPlans(
        state: TableSnapshotState,
        report: HealthReport,
        tableIdentifier: String,
        engine: SqlEngineTarget,
    ): List<MaintenancePlan> {
        val plans = ArrayList<MaintenancePlan>()
        val worstPartitionFilter = buildPartitionPredicate(report)
        val tinyOrSmall = (report.histogram[SizeBucket.TINY_LT_1MB] ?: 0L) +
            (report.histogram[SizeBucket.SMALL_1_TO_16MB] ?: 0L)

        val needsCompaction = tinyOrSmall > 0L ||
            report.deleteOverhead.positionDeleteFiles > 0L ||
            report.deleteOverhead.equalityDeleteFiles > 0L

        if (needsCompaction) {
            when (engine) {
                SqlEngineTarget.SPARK_SQL -> {
                    val whereClause = if (worstPartitionFilter != null) {
                        ",\n  where => '$worstPartitionFilter'"
                    } else {
                        ""
                    }
                    plans += MaintenancePlan(
                        engine = SqlEngineTarget.SPARK_SQL,
                        title = "Compact Small Files & Merge Deletes (Spark SQL)",
                        sql = """
                            |CALL system.rewrite_data_files(
                            |  table => '$tableIdentifier',
                            |  strategy => 'binpack',
                            |  options => map(
                            |    'target-file-size-bytes', '$TARGET_FILE_BYTES',
                            |    'min-input-files', '5',
                            |    'delete-file-threshold', '1'
                            |  )$whereClause
                            |);
                        """.trimMargin(),
                        isDryRun = false,
                        warnings = listOf(
                            "Targeting ${tinyOrSmall} small files (< 16 MB) and ${report.deleteOverhead.positionDeleteFiles + report.deleteOverhead.equalityDeleteFiles} delete files.",
                            "Generate-only mode: verify maintenance window before running on tables with concurrent streaming writers.",
                        ),
                    )
                }
                SqlEngineTarget.TRINO -> {
                    val whereClause = if (worstPartitionFilter != null) {
                        " WHERE $worstPartitionFilter"
                    } else {
                        ""
                    }
                    plans += MaintenancePlan(
                        engine = SqlEngineTarget.TRINO,
                        title = "Optimize Data Files (Trino)",
                        sql = "ALTER TABLE $tableIdentifier EXECUTE optimize(file_size_threshold => '128MB')$whereClause;",
                        isDryRun = false,
                        warnings = listOf("Targeting ${tinyOrSmall} small files (< 16 MB). Review concurrency before executing."),
                    )
                }
                SqlEngineTarget.DUCKDB -> {
                    plans += MaintenancePlan(
                        engine = SqlEngineTarget.DUCKDB,
                        title = "Inspect Candidate Small Files Before Compaction (DuckDB)",
                        sql = """
                            |SELECT file_path, file_size_in_bytes, record_count, partition
                            |FROM iceberg_metadata('$tableIdentifier')
                            |WHERE file_size_in_bytes < 16777216
                            |ORDER BY file_size_in_bytes ASC
                            |LIMIT 200;
                        """.trimMargin(),
                        isDryRun = true,
                        warnings = listOf("DuckDB performs read-only inspection here; execute rewrite_data_files via Spark or Trino."),
                    )
                }
            }
        }

        if (state.snapshots.size > 10 || report.snapshotBloatCount > 10) {
            val branchCount = state.refs.size
            val refNote = if (branchCount > 0) {
                "Table has $branchCount branch/tag ref(s); Iceberg retains snapshots referenced by active tags/branches."
            } else {
                "Verify no time-travel jobs, Flink checkpoints, or tagged releases still reference snapshots older than 7 days."
            }
            when (engine) {
                SqlEngineTarget.SPARK_SQL -> {
                    plans += MaintenancePlan(
                        engine = SqlEngineTarget.SPARK_SQL,
                        title = "Preview Snapshot Expiration (Spark SQL Dry-Run Query)",
                        sql = """
                            |SELECT snapshot_id, committed_at, operation
                            |FROM $tableIdentifier.snapshots
                            |WHERE committed_at < current_timestamp() - INTERVAL 7 DAYS
                            |ORDER BY committed_at DESC;
                        """.trimMargin(),
                        isDryRun = true,
                        warnings = listOf(refNote),
                    )
                    plans += MaintenancePlan(
                        engine = SqlEngineTarget.SPARK_SQL,
                        title = "Expire Old Snapshots Safely (Spark SQL, 7-Day Retention)",
                        sql = """
                            |CALL system.expire_snapshots(
                            |  table => '$tableIdentifier',
                            |  older_than => TIMESTAMPADD(DAY, -7, current_timestamp()),
                            |  retain_last => 5
                            |);
                        """.trimMargin(),
                        isDryRun = false,
                        warnings = listOf(
                            refNote,
                            "Do NOT run remove_orphan_files while streaming/batch writers are in flight; never bypass retention windows.",
                        ),
                    )
                }
                SqlEngineTarget.TRINO -> {
                    plans += MaintenancePlan(
                        engine = SqlEngineTarget.TRINO,
                        title = "Expire Snapshots Safely (Trino, 7-Day Retention)",
                        sql = "ALTER TABLE $tableIdentifier EXECUTE expire_snapshots(retention_threshold => '7d');",
                        isDryRun = false,
                        warnings = listOf(
                            refNote,
                            "Run remove_orphan_files only when no writers are active and retention >= 7d.",
                        ),
                    )
                }
                SqlEngineTarget.DUCKDB -> {
                    plans += MaintenancePlan(
                        engine = SqlEngineTarget.DUCKDB,
                        title = "Audit Old Snapshots (DuckDB Read-Only)",
                        sql = """
                            |SELECT snapshot_id, timestamp_ms, manifest_list
                            |FROM iceberg_snapshots('$tableIdentifier')
                            |ORDER BY timestamp_ms ASC;
                        """.trimMargin(),
                        isDryRun = true,
                        warnings = listOf(refNote),
                    )
                }
            }
        }

        return plans
    }

    private fun generateDeltaPlans(
        state: TableSnapshotState,
        report: HealthReport,
        tableIdentifier: String,
        engine: SqlEngineTarget,
    ): List<MaintenancePlan> {
        val plans = ArrayList<MaintenancePlan>()
        val worstPartitionFilter = buildPartitionPredicate(report)
        val tinyOrSmall = (report.histogram[SizeBucket.TINY_LT_1MB] ?: 0L) +
            (report.histogram[SizeBucket.SMALL_1_TO_16MB] ?: 0L)

        when (engine) {
            SqlEngineTarget.SPARK_SQL -> {
                if (tinyOrSmall > 0L || report.deleteOverhead.deletionVectorCount > 0L) {
                    val whereClause = if (worstPartitionFilter != null) {
                        " WHERE $worstPartitionFilter"
                    } else {
                        ""
                    }
                    plans += MaintenancePlan(
                        engine = SqlEngineTarget.SPARK_SQL,
                        title = "Compact Small Files / Apply Deletion Vectors (Spark SQL)",
                        sql = "OPTIMIZE $tableIdentifier$whereClause;",
                        isDryRun = false,
                        warnings = listOf(
                            "Targeting ${tinyOrSmall} small files (< 16 MB) and ${report.deleteOverhead.deletionVectorCount} deletion vectors.",
                            "Generate-only command: verify active streaming writers will not experience concurrent modification conflicts.",
                        ),
                    )
                }

                plans += MaintenancePlan(
                    engine = SqlEngineTarget.SPARK_SQL,
                    title = "VACUUM Preview (Dry Run, $SAFE_RETENTION_HOURS Hours)",
                    sql = "VACUUM $tableIdentifier RETAIN $SAFE_RETENTION_HOURS HOURS DRY RUN;",
                    isDryRun = true,
                    warnings = listOf(
                        "Always inspect DRY RUN output first.",
                        "Ensure RETAIN hours >= delta.deletedFileRetentionDuration (default 168 hours / 7 days) so active readers and time-travel queries do not fail.",
                    ),
                )

                plans += MaintenancePlan(
                    engine = SqlEngineTarget.SPARK_SQL,
                    title = "VACUUM Unreferenced Files (Safe $SAFE_RETENTION_HOURS-Hour Retention)",
                    sql = "VACUUM $tableIdentifier RETAIN $SAFE_RETENTION_HOURS HOURS;",
                    isDryRun = false,
                    warnings = listOf(
                        "Respects delta.deletedFileRetentionDuration (default 168 hours). NEVER disable retention checks or set RETAIN 0 HOURS with active readers/writers.",
                        "Check for long-running streaming readers before deleting historical files.",
                    ),
                )
            }
            SqlEngineTarget.TRINO -> {
                plans += MaintenancePlan(
                    engine = SqlEngineTarget.TRINO,
                    title = "Optimize Delta Table (Trino)",
                    sql = "ALTER TABLE $tableIdentifier EXECUTE optimize(file_size_threshold => '128MB');",
                    isDryRun = false,
                    warnings = listOf("Targeting ${tinyOrSmall} small files (< 16 MB)."),
                )
                plans += MaintenancePlan(
                    engine = SqlEngineTarget.TRINO,
                    title = "Vacuum Delta Table Safely (Trino, 7-Day Retention)",
                    sql = "ALTER TABLE $tableIdentifier EXECUTE vacuum(retention_threshold => '7d');",
                    isDryRun = false,
                    warnings = listOf("Respects delta.deletedFileRetentionDuration; verify active streaming readers before running."),
                )
            }
            SqlEngineTarget.DUCKDB -> {
                plans += MaintenancePlan(
                    engine = SqlEngineTarget.DUCKDB,
                    title = "Inspect Small Files in Delta Table (DuckDB Read-Only)",
                    sql = """
                        |SELECT filename, size
                        |FROM delta_scan('$tableIdentifier')
                        |LIMIT 100;
                    """.trimMargin(),
                    isDryRun = true,
                    warnings = listOf("DuckDB is used read-only here; run OPTIMIZE and VACUUM RETAIN 168 HOURS DRY RUN via Spark/Databricks."),
                )
            }
        }
        return plans
    }

    private fun buildPartitionPredicate(report: HealthReport): String? {
        val top = report.partitionSkewTopN.firstOrNull() ?: return null
        val display = top.partitionDisplay
        if (display.isBlank() || display == "<unpartitioned>") return null
        // Parse standard "col=val, col2=val2" or "col=val/col2=val2" into SQL equality filter
        val parts = display.split(',', '/')
            .map { it.trim() }
            .mapNotNull { kv ->
                val eqIdx = kv.indexOf('=')
                if (eqIdx <= 0) return@mapNotNull null
                val col = kv.substring(0, eqIdx).trim()
                val rawVal = kv.substring(eqIdx + 1).trim()
                if (col.isEmpty() || rawVal == "null" || rawVal == "__HIVE_DEFAULT_PARTITION__") {
                    return@mapNotNull null
                }
                val formattedVal = if (rawVal.toLongOrNull() != null || rawVal.toDoubleOrNull() != null) {
                    rawVal
                } else {
                    "'${rawVal.replace("'", "''")}'"
                }
                "$col = $formattedVal"
            }
        return if (parts.isEmpty()) null else parts.joinToString(" AND ")
    }
}
