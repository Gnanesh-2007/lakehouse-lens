package com.lakehouselens.diagnostics

import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.DiskMetadataCache
import com.lakehouselens.storage.LocalFileStorage
import com.lakehouselens.storage.S3CompatibleStorage
import com.lakehouselens.storage.S3StorageConfig
import com.lakehouselens.storage.StorageAccessDeniedException
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.io.TempDir
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.S3Configuration
import software.amazon.awssdk.services.s3.model.CreateBucketRequest
import software.amazon.awssdk.services.s3.model.PutObjectRequest
import java.net.URI
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.io.path.relativeTo

/**
 * Integration test against a REAL S3-compatible object store (MinIO, SeaweedFS, R2, Ceph, ...).
 *
 * Skipped unless these environment variables are set:
 *   LAKEHOUSE_S3_ENDPOINT   e.g. http://127.0.0.1:8333
 *   LAKEHOUSE_S3_ACCESS_KEY
 *   LAKEHOUSE_S3_SECRET_KEY
 *
 * The fixture tables are seeded with an independent AWS SDK client (not the code under test),
 * then inspected through [S3CompatibleStorage] and compared with the same tables inspected from
 * local disk. Iceberg fixtures carry absolute local paths in their metadata, so they also
 * exercise the path-rebasing layer against a real bucket.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RealS3ObjectStoreIT {

    private val endpoint: String? = System.getenv("LAKEHOUSE_S3_ENDPOINT")?.takeIf { it.isNotBlank() }
    private val accessKey: String? = System.getenv("LAKEHOUSE_S3_ACCESS_KEY")?.takeIf { it.isNotBlank() }
    private val secretKey: String? = System.getenv("LAKEHOUSE_S3_SECRET_KEY")?.takeIf { it.isNotBlank() }

    private lateinit var seedClient: S3Client
    private lateinit var bucket: String
    private lateinit var fixtures: Path

    private val tables = listOf(
        "delta_real_snappy" to "WHERE region = 'us-east' AND id = 2",
        "delta_real_colmap" to "WHERE event_date = '2026-11-01' AND customer_id = 42",
        "delta_real_zstd" to "WHERE region = 'us-east' AND id = 2",
        "iceberg_real_warehouse/analytics/orders" to "WHERE event_date = '2026-11-01' AND customer_id = 42",
    )

    @BeforeAll
    fun seed() {
        assumeTrue(endpoint != null && accessKey != null && secretKey != null) {
            "Set LAKEHOUSE_S3_ENDPOINT / LAKEHOUSE_S3_ACCESS_KEY / LAKEHOUSE_S3_SECRET_KEY to run the real object-store IT"
        }
        fixtures = listOf(Path.of("../fixture-factory/generated"), Path.of("fixture-factory/generated"))
            .firstOrNull { Files.exists(it) } ?: error("Run fixture-factory/generate_fixtures.py first.")

        seedClient = S3Client.builder()
            .httpClientBuilder(UrlConnectionHttpClient.builder())
            .region(Region.US_EAST_1)
            .endpointOverride(URI.create(endpoint!!))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
            .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
            .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey)))
            .build()

        bucket = "lakehouse-it-" + UUID.randomUUID().toString().take(8)
        seedClient.createBucket(CreateBucketRequest.builder().bucket(bucket).build())

        tables.forEach { (rel, _) ->
            val root = fixtures.resolve(rel)
            Files.walk(root).use { stream ->
                stream.filter { Files.isRegularFile(it) && !it.fileName.toString().let { n -> n == "oracle.json" } }
                    .forEach { file ->
                        val key = rel + "/" + file.relativeTo(root).toString().replace('\\', '/')
                        seedClient.putObject(
                            PutObjectRequest.builder().bucket(bucket).key(key).build(),
                            RequestBody.fromFile(file),
                        )
                    }
            }
        }
    }

    @AfterAll
    fun cleanup() {
        if (!::seedClient.isInitialized) return
        runCatching {
            // Best effort: leave nothing behind on the shared test store.
            var token: String? = null
            do {
                val resp = seedClient.listObjectsV2 { it.bucket(bucket).continuationToken(token) }
                resp.contents().forEach { o -> seedClient.deleteObject { it.bucket(bucket).key(o.key()) } }
                token = if (resp.isTruncated) resp.nextContinuationToken() else null
            } while (token != null)
            seedClient.deleteBucket { it.bucket(bucket) }
        }
        seedClient.close()
    }

    private fun config(prefix: String, access: String = accessKey!!, secret: String = secretKey!!) =
        S3StorageConfig.forMinIO(
            endpoint = endpoint!!,
            bucket = bucket,
            prefix = prefix,
            accessKeyId = access,
            secretAccessKey = secret,
        )

    @Test
    fun `S3 inspection matches local inspection for all real-engine fixtures`(@TempDir cacheDir: Path) {
        val inspector = LakehouseInspector()
        val cache = DiskMetadataCache(cacheDir)
        for ((rel, sql) in tables) {
            val local = inspector.inspect(LocalFileStorage(fixtures.resolve(rel)), includeDeltaStatsForPruning = true)
            val remote = S3CompatibleStorage(config(rel), diskCache = cache).use { storage ->
                inspector.inspect(storage, includeDeltaStatsForPruning = true)
            }
            val label = "table=$rel"
            assertEquals(local.state.format, remote.state.format, label)
            assertEquals(local.state.currentSnapshotId, remote.state.currentSnapshotId, label)
            assertEquals(local.state.snapshots.size, remote.state.snapshots.size, label)
            assertEquals(local.state.files.totalObservedDataFiles, remote.state.files.totalObservedDataFiles, label)
            assertEquals(local.state.files.totalObservedDataBytes, remote.state.files.totalObservedDataBytes, label)
            assertEquals(local.state.files.totalObservedRecords, remote.state.files.totalObservedRecords, label)
            assertEquals(local.healthReport.healthScore, remote.healthReport.healthScore, label)

            val localPrune = inspector.simulatePruning(local, sql)
            val remotePrune = inspector.simulatePruning(remote, sql)
            assertEquals(localPrune.totalFiles, remotePrune.totalFiles, label)
            assertEquals(localPrune.scannedFiles, remotePrune.scannedFiles, label)
            assertEquals(localPrune.skippedFiles, remotePrune.skippedFiles, label)
        }
        // Second pass must be served from the immutable-metadata disk cache.
        val hitsBefore = cache.stats().hits
        S3CompatibleStorage(config("delta_real_snappy"), diskCache = cache).use { storage ->
            LakehouseInspector().inspect(storage, TableFormat.DELTA)
        }
        assertTrue(cache.stats().hits > hitsBefore, "expected disk-cache hits on the second S3 inspection")
    }

    @Test
    fun `list paginates past 1000 keys and honors listLimited`() {
        val keys = 2_300
        val pool = Executors.newFixedThreadPool(16)
        try {
            val futures = (0 until keys).map { i ->
                pool.submit {
                    seedClient.putObject(
                        PutObjectRequest.builder().bucket(bucket).key("paging/obj-%05d.bin".format(i)).build(),
                        RequestBody.fromBytes(byteArrayOf(1, 2, 3)),
                    )
                }
            }
            futures.forEach { it.get(120, TimeUnit.SECONDS) }
        } finally {
            pool.shutdown()
        }
        S3CompatibleStorage(config("")).use { storage ->
            assertEquals(keys, storage.list("paging/").size, "full listing must follow continuation tokens")
            assertEquals(1_500, storage.listLimited("paging/", 1_500).size)
        }
    }

    @Test
    fun `missing keys behave like missing files`() {
        S3CompatibleStorage(config("delta_real_snappy")).use { storage ->
            assertFalse(storage.exists("_delta_log/99999999999999999999.json"))
            assertTrue(storage.exists("_delta_log/00000000000000000000.json"))
            assertThrows<NoSuchElementException> { storage.readBytes("_delta_log/99999999999999999999.json") }
        }
    }

    @Test
    fun `ranged reads and sizes match the local file byte for byte`() {
        val rel = "delta_real_snappy"
        val localFile = Files.walk(fixtures.resolve(rel)).use { s ->
            s.filter { it.toString().endsWith(".snappy.parquet") }.findFirst().get()
        }
        val relKey = localFile.relativeTo(fixtures.resolve(rel)).toString().replace('\\', '/')
        val localBytes = Files.readAllBytes(localFile)
        S3CompatibleStorage(config(rel)).use { storage ->
            assertEquals(localBytes.size.toLong(), storage.fileSize(relKey))
            // Parquet-style access: trailing 8 bytes (footer length + magic), then the footer itself.
            val tail = storage.readRange(relKey, localBytes.size - 8L, 8)
            assertTrue(localBytes.copyOfRange(localBytes.size - 8, localBytes.size).contentEquals(tail))
            val head = storage.readRange(relKey, 0, 4)
            assertTrue(localBytes.copyOfRange(0, 4).contentEquals(head))
            assertTrue(localBytes.contentEquals(storage.readBytes(relKey)))
        }
    }

    @Test
    fun `wrong credentials surface as access denied`() {
        S3CompatibleStorage(config("delta_real_snappy", access = "nope", secret = "nope-nope")).use { storage ->
            assertThrows<StorageAccessDeniedException> {
                storage.readBytes("_delta_log/00000000000000000000.json")
            }
        }
    }

    @Test
    fun `parallel reads over HttpURLConnection return correct bytes`() {
        val rel = "delta_real_snappy"
        val logFiles = Files.list(fixtures.resolve(rel).resolve("_delta_log")).use { s ->
            s.filter { it.fileName.toString().endsWith(".json") }.toList()
        }
        S3CompatibleStorage(config(rel)).use { storage ->
            val pool = Executors.newFixedThreadPool(16)
            try {
                val futures = (0 until 200).map { i ->
                    val f = logFiles[i % logFiles.size]
                    pool.submit<Boolean> {
                        storage.readBytes("_delta_log/" + f.fileName.toString()).contentEquals(Files.readAllBytes(f))
                    }
                }
                assertTrue(futures.all { it.get(120, TimeUnit.SECONDS) })
            } finally {
                pool.shutdown()
            }
        }
    }
}
