package com.lakehouselens.storage

import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayInputStream
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.Path

class StorageModuleTest {

    @Test
    fun `path rebaser handles s3a, s3n, windows file URIs, and replicated folders`() {
        val rebaser = PathRebaser(
            openedRoot = "file:///C:/data/copied_table",
            recordedTableLocations = listOf(
                "s3a://prod-lake/warehouse/orders",
                "file:/D:/build/tmp/orders",
            ),
        )

        assertEquals(
            "metadata/snap-123.avro",
            rebaser.toRelative("s3://prod-lake/warehouse/orders/metadata/snap-123.avro"),
        )
        assertEquals(
            "metadata/snap-123.avro",
            rebaser.toRelative("s3n://prod-lake/warehouse/orders/metadata/snap-123.avro"),
        )
        assertEquals(
            "data/part-000.parquet",
            rebaser.toRelative("file:/D:/build/tmp/orders/data/part-000.parquet"),
        )
        assertEquals(
            "file:///C:/data/copied_table/metadata/v2.metadata.json",
            rebaser.resolveUnderRoot("s3a://prod-lake/warehouse/orders/metadata/v2.metadata.json"),
        )
    }

    @Test
    fun `disk metadata cache caches immutable files only and supports LRU eviction and clearCache`(@TempDir tmp: Path) {
        val cache = DiskMetadataCache(tmp.resolve("cache"), maxBytes = 100L)
        assertFalse(DiskMetadataCache.isImmutableArtifact("_delta_log/_last_checkpoint"))
        assertFalse(DiskMetadataCache.isImmutableArtifact("metadata/version-hint.text"))
        assertTrue(DiskMetadataCache.isImmutableArtifact("metadata/snap-1.avro"))
        assertTrue(DiskMetadataCache.isImmutableArtifact("metadata/v10.metadata.json.gz"))
        assertTrue(DiskMetadataCache.isImmutableArtifact("_delta_log/00000000000000000001.json"))
        assertTrue(DiskMetadataCache.isImmutableArtifact("_delta_log/00000000000000000010.checkpoint.parquet"))
        assertTrue(DiskMetadataCache.isImmutableArtifact("_delta_log/_sidecars/part-1.parquet"))

        var loads = 0
        val p1 = cache.getOrLoadBytes("scope1", "metadata/snap-1.avro") {
            loads++
            ByteArray(40) { 1 }
        }
        val p1Again = cache.getOrLoadBytes("scope1", "metadata/snap-1.avro") {
            loads++
            ByteArray(40) { 2 }
        }
        assertEquals(1, loads)
        assertArrayEquals(p1, p1Again)

        // Volatile pointer is never cached
        cache.getOrLoadBytes("scope1", "_delta_log/_last_checkpoint") {
            loads++
            "{\"version\":1}".toByteArray()
        }
        cache.getOrLoadBytes("scope1", "_delta_log/_last_checkpoint") {
            loads++
            "{\"version\":2}".toByteArray()
        }
        assertEquals(3, loads)

        // Force LRU eviction (40 + 45 + 45 > 100)
        cache.getOrLoadBytes("scope1", "metadata/snap-2.avro") { ByteArray(45) { 2 } }
        cache.getOrLoadBytes("scope1", "metadata/snap-3.avro") { ByteArray(45) { 3 } }
        val stats = cache.stats()
        assertTrue(stats.totalBytes <= 100L)

        // Fingerprinted versioned Delta commits cache cleanly, un-fingerprinted skips stale hits
        assertTrue(DiskMetadataCache.isVersionedDeltaArtifact("_delta_log/00000000000000000000.json"))
        var deltaLoads = 0
        val d1 = cache.getOrLoadBytes("scope1", "_delta_log/00000000000000000000.json", contentFingerprint = "etag-a:10") {
            deltaLoads++
            "{\"v\":1}".toByteArray()
        }
        val d1Cached = cache.getOrLoadBytes("scope1", "_delta_log/00000000000000000000.json", contentFingerprint = "etag-a:10") {
            deltaLoads++
            "{\"v\":1}".toByteArray()
        }
        val d2NewTable = cache.getOrLoadBytes("scope1", "_delta_log/00000000000000000000.json", contentFingerprint = "etag-b:10") {
            deltaLoads++
            "{\"v\":2}".toByteArray()
        }
        assertEquals(2, deltaLoads)
        assertArrayEquals(d1, d1Cached)
        assertEquals("{\"v\":2}", d2NewTable.toString(Charsets.UTF_8))

        cache.clearCache()
        assertEquals(0, cache.stats().entryCount)
        assertEquals(0L, cache.stats().totalBytes)
    }

    @Test
    fun `s3 storage buffers readahead and caches Parquet footer in minimal HTTP GETs`(@TempDir tmp: Path) {
        val fakePayload = ByteArray(100_000) { (it % 127).toByte() }
        var rangeGetCount = 0

        val transport = object : S3Transport {
            override fun headSize(bucket: String, key: String): Long? =
                if (key == "warehouse/tbl/_delta_log/00000000000000000010.checkpoint.parquet") {
                    fakePayload.size.toLong()
                } else {
                    null
                }

            override fun getObjectBytes(bucket: String, key: String, cancellation: CancellationSignal): ByteArray =
                fakePayload.copyOf()

            override fun getObjectRange(
                bucket: String,
                key: String,
                startInclusive: Long,
                endInclusive: Long,
                cancellation: CancellationSignal,
            ): ByteArray {
                rangeGetCount++
                return fakePayload.copyOfRange(startInclusive.toInt(), endInclusive.toInt() + 1)
            }

            override fun getObjectStream(bucket: String, key: String, cancellation: CancellationSignal): InputStream =
                ByteArrayInputStream(fakePayload)

            override fun listObjects(
                bucket: String,
                prefix: String,
                maxEntries: Int,
                cancellation: CancellationSignal,
            ): List<StorageEntry> = emptyList()

            override fun close() {}
        }

        val r2Config = S3StorageConfig.forCloudflareR2(
            accountEndpoint = "https://acct.r2.cloudflarestorage.com",
            bucket = "lake-bucket",
            prefix = "warehouse/tbl",
            accessKeyId = "ak",
            secretAccessKey = "sk",
        ).copy(readaheadBytes = 32_768, footerCacheBytes = 16_384)

        assertEquals("auto", r2Config.region)
        assertFalse(r2Config.forcePathStyle)

        val storage = S3CompatibleStorage(
            config = r2Config,
            diskCache = DiskMetadataCache(tmp.resolve("s3cache")),
            transport = transport,
        )

        val path = "_delta_log/00000000000000000010.checkpoint.parquet"
        // Simulate Parquet footer magic + length + Thrift metadata tail reads -> served by ONE footer GET
        val magic = storage.readRange(path, 99_996L, 4)
        val meta = storage.readRange(path, 92_000L, 4096)
        assertArrayEquals(fakePayload.copyOfRange(99_996, 100_000), magic)
        assertArrayEquals(fakePayload.copyOfRange(92_000, 96_096), meta)
        assertEquals(1, rangeGetCount)

        // Simulate sequential forward reads -> served by ONE readahead GET
        val s1 = storage.readRange(path, 4L, 1024)
        val s2 = storage.readRange(path, 1028L, 2048)
        assertArrayEquals(fakePayload.copyOfRange(4, 1028), s1)
        assertArrayEquals(fakePayload.copyOfRange(1028, 3076), s2)
        assertEquals(2, rangeGetCount)

        // Cancellation aborts immediately
        val sig = AtomicCancellationSignal().apply { cancel() }
        assertThrows(OperationCancelledException::class.java) {
            storage.readBytes(path, sig)
        }
    }

    @Test
    fun `storage detector identifies uniform table with both Iceberg and Delta`(@TempDir tmp: Path) {
        Files.createDirectories(tmp.resolve("metadata"))
        Files.writeString(tmp.resolve("metadata/version-hint.text"), "1")
        Files.createDirectories(tmp.resolve("_delta_log"))
        Files.writeString(tmp.resolve("_delta_log/00000000000000000000.json"), "{}")

        val local = LocalFileStorage(tmp)
        val detected = StorageDetector.detect(local)
        assertTrue(detected.hasIceberg)
        assertTrue(detected.hasDelta)
        assertTrue(detected.isUniForm)
    }

    @Test
    fun `relative table locations recorded by the writer resolve under the opened root`() {
        val withRecorded = PathRebaser(
            openedRoot = "C:/tables/uuid",
            recordedTableLocations = listOf("data/persistent/uuid"),
        )
        assertEquals(
            "metadata/snap-1.avro",
            withRecorded.toRelative("data/persistent/uuid/metadata/snap-1.avro"),
        )
        // Without a recorded location, a path containing /metadata/ is anchored on it.
        val bare = PathRebaser(openedRoot = "C:/tables/uuid")
        assertEquals(
            "metadata/snap-2.avro",
            bare.toRelative("some/other/dir/metadata/snap-2.avro"),
        )
        // Plain relative paths inside the table are untouched.
        assertEquals("metadata/v1.metadata.json", bare.toRelative("metadata/v1.metadata.json"))
        assertEquals("data/part-0.parquet", bare.toRelative("data/part-0.parquet"))
    }

    @Test
    fun `handles POSIX macOS-Linux paths, MinIO config, S3 pagination, 403, 404, and 503 throttling`() {
        val posixRebaser = PathRebaser(
            openedRoot = "/Users/dataeng/warehouse/orders",
            recordedTableLocations = listOf("s3://prod-bucket/warehouse/orders"),
        )
        assertEquals(
            "metadata/v1.metadata.json",
            posixRebaser.toRelative("s3://prod-bucket/warehouse/orders/metadata/v1.metadata.json"),
        )
        assertEquals(
            "/Users/dataeng/warehouse/orders/data/part-0.parquet",
            posixRebaser.resolveUnderRoot("s3a://prod-bucket/warehouse/orders/data/part-0.parquet"),
        )

        val minio = S3StorageConfig.forMinIO(
            endpoint = "http://localhost:9000",
            bucket = "lake",
            prefix = "tbl",
            accessKeyId = "minio",
            secretAccessKey = "minio123",
        )
        assertTrue(minio.forcePathStyle)
        assertEquals("http://localhost:9000", minio.endpoint)

        // Test AwsSdkS3Transport pagination, 403 Access Denied, 404 Not Found, and 503 throttling retries
        var listCalls = 0
        var getCalls = 0
        val fakeClient = java.lang.reflect.Proxy.newProxyInstance(
            software.amazon.awssdk.services.s3.S3Client::class.java.classLoader,
            arrayOf(software.amazon.awssdk.services.s3.S3Client::class.java),
        ) { _, method, args ->
            when (method.name) {
                "listObjectsV2" -> {
                    listCalls++
                    val req = args!![0] as software.amazon.awssdk.services.s3.model.ListObjectsV2Request
                    if (req.continuationToken() == null) {
                        software.amazon.awssdk.services.s3.model.ListObjectsV2Response.builder()
                            .contents(
                                software.amazon.awssdk.services.s3.model.S3Object.builder().key("tbl/metadata/v1.metadata.json").size(100L).build(),
                            )
                            .isTruncated(true)
                            .nextContinuationToken("page-2")
                            .build()
                    } else {
                        software.amazon.awssdk.services.s3.model.ListObjectsV2Response.builder()
                            .contents(
                                software.amazon.awssdk.services.s3.model.S3Object.builder().key("tbl/metadata/v2.metadata.json").size(200L).build(),
                            )
                            .isTruncated(false)
                            .build()
                    }
                }
                "headObject" -> {
                    val req = args!![0] as software.amazon.awssdk.services.s3.model.HeadObjectRequest
                    when {
                        req.key().endsWith("missing") -> throw software.amazon.awssdk.services.s3.model.NoSuchKeyException.builder().statusCode(404).message("Not Found").build()
                        req.key().endsWith("forbidden") -> throw software.amazon.awssdk.services.s3.model.S3Exception.builder().statusCode(403).message("Access Denied").build()
                        else -> software.amazon.awssdk.services.s3.model.HeadObjectResponse.builder().contentLength(42L).build()
                    }
                }
                "getObject" -> {
                    getCalls++
                    throw software.amazon.awssdk.services.s3.model.S3Exception.builder().statusCode(503).message("SlowDown").build()
                }
                "close" -> null
                else -> error("Unexpected call: ${method.name}")
            }
        } as software.amazon.awssdk.services.s3.S3Client

        val transport = AwsSdkS3Transport(fakeClient, rootPrefix = "tbl", maxThrottleRetries = 2, baseRetryDelayMs = 1L)
        val s3Storage = S3CompatibleStorage(minio, transport = transport)

        val listed = s3Storage.list("metadata")
        assertEquals(2, listed.size)
        assertEquals(2, listCalls)
        assertEquals("metadata/v2.metadata.json", listed[1].path)

        assertFalse(s3Storage.exists("missing"))
        assertThrows(StorageAccessDeniedException::class.java) {
            s3Storage.exists("forbidden")
        }
        assertThrows(StorageThrottledException::class.java) {
            s3Storage.readBytes("throttled.json")
        }
        assertEquals(3, getCalls) // initial attempt + 2 retries
    }

    @Test
    fun `bounded slice cache enforces cap and supports scattered multi-offset reads without thrashing`() {
        val fileBytes = ByteArray(100_000) { (it % 97).toByte() }
        var rangeCalls = 0
        val transport = object : S3Transport {
            override fun headSize(bucket: String, key: String): Long = fileBytes.size.toLong()
            override fun getObjectBytes(bucket: String, key: String, cancellation: CancellationSignal): ByteArray = fileBytes
            override fun getObjectRange(bucket: String, key: String, startInclusive: Long, endInclusive: Long, cancellation: CancellationSignal): ByteArray {
                rangeCalls++
                return fileBytes.copyOfRange(startInclusive.toInt(), endInclusive.toInt() + 1)
            }
            override fun getObjectStream(bucket: String, key: String, cancellation: CancellationSignal): InputStream = ByteArrayInputStream(fileBytes)
            override fun listObjects(bucket: String, prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry> = emptyList()
            override fun close() {}
        }

        // Test scattered non-overlapping slices within ONE file
        val singleFileStorage = S3CompatibleStorage(
            config = S3StorageConfig.forMinIO("http://localhost:9000", "b", "p", "a", "s").copy(
                readaheadBytes = 4096,
                footerCacheBytes = 4096,
                maxSliceCacheBytes = 64 * 1024L,
            ),
            transport = transport,
        )
        val p = "part-0.parquet"
        assertArrayEquals(fileBytes.copyOfRange(10, 20), singleFileStorage.readRange(p, 10, 10))
        assertArrayEquals(fileBytes.copyOfRange(50_000, 50_010), singleFileStorage.readRange(p, 50_000, 10))
        assertArrayEquals(fileBytes.copyOfRange(98_000, 98_010), singleFileStorage.readRange(p, 98_000, 10))
        assertEquals(3, rangeCalls)
        // Re-reading all 3 scattered offsets hits cached slices with 0 extra GETs
        assertArrayEquals(fileBytes.copyOfRange(10, 20), singleFileStorage.readRange(p, 10, 10))
        assertArrayEquals(fileBytes.copyOfRange(50_000, 50_010), singleFileStorage.readRange(p, 50_000, 10))
        assertArrayEquals(fileBytes.copyOfRange(98_000, 98_010), singleFileStorage.readRange(p, 98_000, 10))
        assertEquals(3, rangeCalls)

        // Read across 100 distinct keys and verify total cached bytes stays strictly <= 64 KB
        for (i in 0 until 100) {
            singleFileStorage.readRange("sidecar-$i.parquet", 0, 1024)
        }
        assertTrue(singleFileStorage.sliceCache.totalCachedBytes() <= 64 * 1024L)
    }

    @Test
    fun `s3 storage invalidates stale Delta commits via ETag, cleans volatile temp files, handles 403 missing-key probes, and closes handles`(@TempDir tmp: Path) {
        val cache = DiskMetadataCache(tmp.resolve("diskcache"))
        var currentEtag = "etag-v1"
        var currentBody = "{\"protocol\":1}".toByteArray()
        var gets = 0

        val transport = object : S3Transport {
            override fun headSize(bucket: String, key: String): Long = currentBody.size.toLong()
            override fun headMetadata(bucket: String, key: String): S3ObjectMeta =
                S3ObjectMeta(sizeBytes = currentBody.size.toLong(), etag = currentEtag)
            override fun getObjectBytes(bucket: String, key: String, cancellation: CancellationSignal): ByteArray {
                gets++
                return currentBody
            }
            override fun getObjectRange(bucket: String, key: String, startInclusive: Long, endInclusive: Long, cancellation: CancellationSignal): ByteArray = currentBody
            override fun getObjectStream(bucket: String, key: String, cancellation: CancellationSignal): InputStream {
                gets++
                return ByteArrayInputStream(currentBody)
            }
            override fun listObjects(bucket: String, prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry> = emptyList()
            override fun close() {}
        }

        val cfg = S3StorageConfig.forMinIO("http://localhost:9000", "b", "tbl", "ak", "sk")
        S3CompatibleStorage(cfg, diskCache = cache, transport = transport).use { s1 ->
            assertEquals("{\"protocol\":1}", s1.readBytes("_delta_log/00000000000000000000.json").toString(Charsets.UTF_8))
        }
        S3CompatibleStorage(cfg, diskCache = cache, transport = transport).use { s2 ->
            // Same ETag -> disk cache hit (gets remains 1)
            assertEquals("{\"protocol\":1}", s2.readBytes("_delta_log/00000000000000000000.json").toString(Charsets.UTF_8))
        }
        assertEquals(1, gets)

        // Table dropped and recreated at same path with new ETag -> must NOT serve stale commit
        currentEtag = "etag-v2"
        currentBody = "{\"protocol\":99}".toByteArray()
        var volatileFilePath: Path? = null
        S3CompatibleStorage(cfg, diskCache = cache, transport = transport).use { s3 ->
            assertEquals("{\"protocol\":99}", s3.readBytes("_delta_log/00000000000000000000.json").toString(Charsets.UTF_8))
            volatileFilePath = s3.materializeLocalFile("_delta_log/_last_checkpoint")
            assertTrue(Files.exists(volatileFilePath!!))
        }
        assertEquals(3, gets)
        // Volatile temp file deleted on close()
        assertFalse(Files.exists(volatileFilePath!!))

        // Locked-down IAM policy: 403 returned for missing _last_checkpoint & version-hint.text, commit JSON readable
        val iamTransport = object : S3Transport {
            override fun headSize(bucket: String, key: String): Long? = headMetadata(bucket, key)?.sizeBytes
            override fun headMetadata(bucket: String, key: String): S3ObjectMeta? {
                return if (key.endsWith("00000000000000000000.json")) {
                    S3ObjectMeta(10L, "e")
                } else {
                    throw StorageAccessDeniedException("403 missing key without ListBucket")
                }
            }
            override fun getObjectBytes(bucket: String, key: String, cancellation: CancellationSignal): ByteArray = ByteArray(0)
            override fun getObjectRange(bucket: String, key: String, startInclusive: Long, endInclusive: Long, cancellation: CancellationSignal): ByteArray = ByteArray(0)
            override fun getObjectStream(bucket: String, key: String, cancellation: CancellationSignal): InputStream = ByteArrayInputStream(ByteArray(0))
            override fun listObjects(bucket: String, prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry> =
                throw StorageAccessDeniedException("403 ListBucket denied")
            override fun close() {}
        }
        S3CompatibleStorage(cfg, transport = iamTransport).use { s4 ->
            val detected = StorageDetector.detect(s4)
            assertTrue(detected.hasDelta)
            assertFalse(detected.hasIceberg)
        }

        // BuiltS3ClientHandle.close() deterministically closes registered closeables
        var closedCount = 0
        val dummyClient = java.lang.reflect.Proxy.newProxyInstance(
            software.amazon.awssdk.services.s3.S3Client::class.java.classLoader,
            arrayOf(software.amazon.awssdk.services.s3.S3Client::class.java),
        ) { _, m, _ -> if (m.name == "close") { closedCount++; null } else null } as software.amazon.awssdk.services.s3.S3Client
        val handle = BuiltS3ClientHandle(
            s3Client = dummyClient,
            closeables = listOf(AutoCloseable { closedCount++ }, AutoCloseable { closedCount++ }),
        )
        handle.close()
        assertEquals(3, closedCount)
    }

    @Test
    fun `cancelling signal aborts stalled stream mid-read without waiting for socket read timeout`() {
        val streamClosed = java.util.concurrent.CountDownLatch(1)
        val enteredRead = java.util.concurrent.CountDownLatch(1)
        val stalledStream = object : InputStream() {
            override fun read(): Int = read(ByteArray(1), 0, 1)
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                enteredRead.countDown()
                if (!streamClosed.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
                    error("Stream read timed out without abort/close!")
                }
                throw java.io.IOException("Stream aborted/closed mid-read")
            }

            override fun close() {
                streamClosed.countDown()
            }
        }

        val stalledTransport = object : S3Transport {
            override fun headSize(bucket: String, key: String): Long = 100L
            override fun getObjectBytes(bucket: String, key: String, cancellation: CancellationSignal): ByteArray = ByteArray(0)
            override fun getObjectRange(bucket: String, key: String, startInclusive: Long, endInclusive: Long, cancellation: CancellationSignal): ByteArray = ByteArray(0)
            override fun getObjectStream(bucket: String, key: String, cancellation: CancellationSignal): InputStream = stalledStream
            override fun listObjects(bucket: String, prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry> = emptyList()
            override fun close() {}
        }

        val abortedCount = java.util.concurrent.atomic.AtomicInteger(0)
        val responseStream = software.amazon.awssdk.core.ResponseInputStream(
            software.amazon.awssdk.services.s3.model.GetObjectResponse.builder().build(),
            software.amazon.awssdk.http.AbortableInputStream.create(stalledStream) {
                abortedCount.incrementAndGet()
                streamClosed.countDown()
            },
        )
        val cfg = S3StorageConfig.forMinIO("http://localhost:9000", "b", "tbl", "ak", "sk").copy(readTimeoutMs = 60_000L)
        val dummyClient = java.lang.reflect.Proxy.newProxyInstance(
            software.amazon.awssdk.services.s3.S3Client::class.java.classLoader,
            arrayOf(software.amazon.awssdk.services.s3.S3Client::class.java),
        ) { _, m, _ ->
            when (m.name) {
                "getObject" -> responseStream
                "close" -> null
                else -> null
            }
        } as software.amazon.awssdk.services.s3.S3Client

        val awsTransport = AwsSdkS3Transport(dummyClient, rootPrefix = "tbl")
        val signal = AtomicCancellationSignal()
        val thrown = java.util.concurrent.atomic.AtomicReference<Throwable?>()
        val finished = java.util.concurrent.CountDownLatch(1)

        val t = Thread {
            try {
                awsTransport.getObjectBytes("b", "tbl/_delta_log/00000000000000000000.json", signal)
            } catch (ex: Throwable) {
                thrown.set(ex)
            } finally {
                finished.countDown()
            }
        }.apply { isDaemon = true; start() }

        assertTrue(enteredRead.await(2, java.util.concurrent.TimeUnit.SECONDS))
        val t0 = System.nanoTime()
        signal.cancel()
        assertTrue(finished.await(2, java.util.concurrent.TimeUnit.SECONDS))
        val cancelLatencyMs = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0)

        assertTrue(thrown.get() is OperationCancelledException, "Expected OperationCancelledException, got ${thrown.get()}")
        assertTrue(abortedCount.get() >= 1, "Expected ResponseInputStream.abort() to fire")
        assertTrue(cancelLatencyMs < 1000L, "Stalled stream cancel took ${cancelLatencyMs}ms")

        // Also verify S3CompatibleStorage.materializeLocalFile aborts stalled stream mid-read
        val sClosed2 = java.util.concurrent.CountDownLatch(1)
        val eRead2 = java.util.concurrent.CountDownLatch(1)
        val stalled2 = object : InputStream() {
            override fun read(): Int = read(ByteArray(1), 0, 1)
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                eRead2.countDown()
                sClosed2.await(10, java.util.concurrent.TimeUnit.SECONDS)
                throw java.io.IOException("Stream aborted")
            }
            override fun close() { sClosed2.countDown() }
        }
        val t2 = object : S3Transport by stalledTransport {
            override fun getObjectStream(bucket: String, key: String, cancellation: CancellationSignal): InputStream = stalled2
        }
        val storage = S3CompatibleStorage(cfg, transport = t2)
        val sig2 = AtomicCancellationSignal()
        val thrown2 = java.util.concurrent.atomic.AtomicReference<Throwable?>()
        val fin2 = java.util.concurrent.CountDownLatch(1)
        Thread {
            try {
                storage.materializeLocalFile("_delta_log/_last_checkpoint", sig2)
            } catch (ex: Throwable) {
                thrown2.set(ex)
            } finally {
                fin2.countDown()
            }
        }.apply { isDaemon = true; start() }
        assertTrue(eRead2.await(2, java.util.concurrent.TimeUnit.SECONDS))
        sig2.cancel()
        assertTrue(fin2.await(2, java.util.concurrent.TimeUnit.SECONDS))
        assertTrue(thrown2.get() is OperationCancelledException)
        storage.close()
        t.join(1000)
    }
}
