package com.lakehouselens.plugin

import com.intellij.openapi.project.Project
import com.lakehouselens.diagnostics.DemoLakehouseGenerator
import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.DiskMetadataCache
import com.lakehouselens.storage.LocalFileStorage
import com.lakehouselens.storage.OperationCancelledException
import com.lakehouselens.storage.PathRebaser
import com.lakehouselens.storage.StorageEntry
import com.lakehouselens.storage.S3StorageConfig
import com.lakehouselens.storage.TableStorage
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.InputStream
import java.lang.reflect.Proxy
import java.nio.file.Path
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class LakehouseProjectServiceTest {

    private val freeStatus = LicenseStatus(
        isProActive = false,
        licensedTo = null,
        isEvaluation = false,
        detail = "Free",
    )

    private val proStatus = LicenseStatus(
        isProActive = true,
        licensedTo = "Test Engineer",
        isEvaluation = false,
        detail = "Pro",
    )

    private fun fakeProject(): Project =
        Proxy.newProxyInstance(
            Project::class.java.classLoader,
            arrayOf(Project::class.java),
        ) { _, method, _ ->
            when (method.name) {
                "isDisposed" -> false
                "getName" -> "test-project"
                else -> null
            }
        } as Project

    private fun newTestService(
        tmp: Path,
        store: ConnectionConfigStore = ConnectionConfigStore(),
        vault: MutableMap<String, StoredS3Credentials> = ConcurrentHashMap(),
    ): Pair<LakehouseProjectService, CoroutineScope> {
        val cs = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val service = LakehouseProjectService(fakeProject(), cs)
        service.connectionStoreProvider = { store }
        service.diskCacheFactory = { DiskMetadataCache(tmp.resolve("disk-cache")) }
        service.backgroundProgressRunner = { _, block -> block() }
        service.vaultSave = { id, creds -> vault["$id:${creds.accessKeyId}"] = creds }
        service.vaultLoad = { id, key -> vault["$id:$key"] }
        service.vaultClear = { id, key -> vault.remove("$id:$key") }
        return service to cs
    }

    private fun <T> awaitCondition(timeoutMs: Long = 5_000L, probe: () -> T?): T {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (System.nanoTime() < deadline) {
            probe()?.let { return it }
            Thread.sleep(10)
        }
        throw AssertionError("Timed out after ${timeoutMs}ms waiting for condition")
    }

    @Test
    fun `saveRemoteProfileAsync rolls back a new secret on profile save failure without clearing existing secrets`(
        @TempDir tmp: Path,
    ) = runBlocking {
        val store = ConnectionConfigStore()
        val vault = ConcurrentHashMap<String, StoredS3Credentials>()
        val (service, cs) = newTestService(tmp, store, vault)
        try {
            service.licenseStatusProvider = { freeStatus }

            // Case 1: New profile passes assertCanSave, stores secret, then loses race to concurrent insert -> secret rolled back
            val savedDuringVaultSave = AtomicBoolean(false)
            service.vaultSave = { id, creds ->
                vault["$id:${creds.accessKeyId}"] = creds
                if (savedDuringVaultSave.compareAndSet(false, true)) {
                    store.upsertProfile(
                        ConnectionProfile(
                            id = "competitor-1",
                            displayName = "Competitor",
                            kind = ConnectionKind.S3,
                            bucket = "comp-bucket",
                            authMode = "DEFAULT_CHAIN",
                        ),
                    )
                }
            }

            val raceResult = CompletableFuture<Result<ConnectionProfile>>()
            val raceJob = service.saveRemoteProfileAsync(
                ConnectionProfile(
                    id = "race-new",
                    displayName = "Race New",
                    kind = ConnectionKind.S3,
                    bucket = "race-bucket",
                    authMode = "STATIC_KEYS",
                    accessKeyId = "AKIARACE",
                ),
                StoredS3Credentials("AKIARACE", "secret-race"),
            ) { raceResult.complete(it) }
            raceJob.join()

            val res1 = raceResult.get(5, TimeUnit.SECONDS)
            assertTrue(res1.isFailure)
            assertTrue(res1.exceptionOrNull() is ProLicenseRequiredException)
            assertNull(vault["race-new:AKIARACE"], "New profile secret must be rolled back when profile persistence fails")
            assertEquals(listOf("competitor-1"), store.listProfiles().map { it.id })

            // Case 2: Existing profile update fails on upsert -> pre-existing secret must NOT be cleared
            vault["competitor-1:AKIAEXIST"] = StoredS3Credentials("AKIAEXIST", "old-secret")
            store.upsertProfile(
                ConnectionProfile(
                    id = "existing-1",
                    displayName = "Existing",
                    kind = ConnectionKind.S3,
                    bucket = "b1",
                    authMode = "STATIC_KEYS",
                    accessKeyId = "AKIAEXIST",
                ),
            )
            val preExistingSecret = StoredS3Credentials("AKIAEXIST", "kept-secret")
            vault["existing-1:AKIAEXIST"] = preExistingSecret

            val swapOnSave = AtomicBoolean(false)
            service.vaultSave = { id, creds ->
                vault["$id:${creds.accessKeyId}"] = creds
                if (swapOnSave.compareAndSet(false, true)) {
                    // Remove existing-1 and fill the 1 Free remote slot with another profile before upsertProfileGuarded
                    store.removeProfile("existing-1")
                    store.upsertProfile(
                        ConnectionProfile(
                            id = "other-2",
                            displayName = "Other",
                            kind = ConnectionKind.R2,
                            bucket = "r2",
                            authMode = "DEFAULT_CHAIN",
                        ),
                    )
                }
            }

            val updateResult = CompletableFuture<Result<ConnectionProfile>>()
            service.saveRemoteProfileAsync(
                ConnectionProfile(
                    id = "existing-1",
                    displayName = "Existing Updated",
                    kind = ConnectionKind.S3,
                    bucket = "b1",
                    authMode = "STATIC_KEYS",
                    accessKeyId = "AKIAEXIST",
                ),
                StoredS3Credentials("AKIAEXIST", "updated-secret"),
            ) { updateResult.complete(it) }.join()

            val res2 = updateResult.get(5, TimeUnit.SECONDS)
            assertTrue(res2.isFailure)
            assertTrue(vault.containsKey("existing-1:AKIAEXIST"), "Existing profile secret must not be cleared on update failure")
        } finally {
            cs.cancel()
        }
    }

    @Test
    fun `saveRemoteProfileAsync deletes orphaned vault keys when rotating key or switching away from STATIC_KEYS`(
        @TempDir tmp: Path,
    ) = runBlocking {
        val store = ConnectionConfigStore()
        val vault = ConcurrentHashMap<String, StoredS3Credentials>()
        val (service, cs) = newTestService(tmp, store, vault)
        try {
            service.licenseStatusProvider = { proStatus }

            val p1 = ConnectionProfile(
                id = "prof-1",
                displayName = "Prod",
                kind = ConnectionKind.S3,
                bucket = "prod-bucket",
                authMode = "STATIC_KEYS",
                accessKeyId = "AKIAOLD",
            )
            val f1 = CompletableFuture<Result<ConnectionProfile>>()
            service.saveRemoteProfileAsync(p1, StoredS3Credentials("AKIAOLD", "s1")) { f1.complete(it) }.join()
            assertTrue(f1.get(5, TimeUnit.SECONDS).isSuccess)
            assertTrue(vault.containsKey("prof-1:AKIAOLD"))

            // Rotate access key -> old vault entry removed
            val f2 = CompletableFuture<Result<ConnectionProfile>>()
            service.saveRemoteProfileAsync(
                p1.copy(accessKeyId = "AKIANEW"),
                StoredS3Credentials("AKIANEW", "s2"),
            ) { f2.complete(it) }.join()
            assertTrue(f2.get(5, TimeUnit.SECONDS).isSuccess)
            assertFalse(vault.containsKey("prof-1:AKIAOLD"), "Rotated old key must be cleared from PasswordSafe")
            assertTrue(vault.containsKey("prof-1:AKIANEW"))

            // Switch to PROFILE auth -> remaining static key removed
            val f3 = CompletableFuture<Result<ConnectionProfile>>()
            service.saveRemoteProfileAsync(
                p1.copy(authMode = "PROFILE", awsProfileName = "prod-sso", accessKeyId = ""),
                null,
            ) { f3.complete(it) }.join()
            assertTrue(f3.get(5, TimeUnit.SECONDS).isSuccess)
            assertFalse(vault.containsKey("prof-1:AKIANEW"), "Switched auth mode must clear orphaned static key")
        } finally {
            cs.cancel()
        }
    }

    @Test
    fun `inspectConnectionProfile ignores late pre-flight failures and superseded remote loads`(
        @TempDir tmp: Path,
    ) = runBlocking {
        val demoDir = DemoLakehouseGenerator.generate(tmp.resolve("ecommerce_orders"))
        val (service, cs) = newTestService(tmp)
        try {
            service.licenseStatusProvider = { freeStatus }

            // Phase A: late failure after newer local inspection succeeded
            val enteredVault = CountDownLatch(1)
            val releaseVault = CountDownLatch(1)
            service.vaultLoad = { _, _ ->
                enteredVault.countDown()
                releaseVault.await(5, TimeUnit.SECONDS)
                throw IllegalStateException("Vault locked")
            }

            val remoteProfile = ConnectionProfile(
                id = "rem-slow",
                displayName = "Slow Remote",
                kind = ConnectionKind.S3,
                bucket = "slow-bucket",
                authMode = "STATIC_KEYS",
                accessKeyId = "AKIA1",
            )
            val remoteJob = service.inspectConnectionProfile(remoteProfile)
            assertTrue(enteredVault.await(5, TimeUnit.SECONDS))

            val localJob = service.inspectLocalTable(demoDir)
            localJob.join()
            val readyAfterLocal = service.currentState()
            assertTrue(readyAfterLocal is InspectionUiState.Ready, "Expected Ready local state, got $readyAfterLocal")

            releaseVault.countDown()
            remoteJob.join()

            val stateAfterLateFail = service.currentState()
            assertTrue(stateAfterLateFail is InspectionUiState.Ready, "Late remote failure overwrote Ready state: $stateAfterLateFail")
            assertEquals("ecommerce_orders", (stateAfterLateFail as InspectionUiState.Ready).bundle.state.tableId)

            // Phase B: superseded slow vault success (no exception) must ALSO not overwrite active local table
            val enteredVault2 = CountDownLatch(1)
            val releaseVault2 = CountDownLatch(1)
            service.vaultLoad = { _, _ ->
                enteredVault2.countDown()
                releaseVault2.await(5, TimeUnit.SECONDS)
                StoredS3Credentials("AKIA1", "secret")
            }

            val remoteJob2 = service.inspectConnectionProfile(remoteProfile.copy(id = "rem-slow-2"))
            assertTrue(enteredVault2.await(5, TimeUnit.SECONDS))

            val localJob2 = service.inspectLocalTable(demoDir)
            localJob2.join()
            assertTrue(service.currentState() is InspectionUiState.Ready)

            releaseVault2.countDown()
            remoteJob2.join()
            Thread.sleep(50)

            val stateAfterSuperseded = service.currentState()
            assertTrue(
                stateAfterSuperseded is InspectionUiState.Ready &&
                    stateAfterSuperseded.bundle.state.tableId == "ecommerce_orders",
                "Superseded remote load replaced newer local table: $stateAfterSuperseded",
            )
        } finally {
            cs.cancel()
        }
    }

    @Test
    fun `simulatePruningAsync and computeSnapshotDiffAsync drop stale results when snapshot or table changes mid-flight`(
        @TempDir tmp: Path,
    ) = runBlocking {
        val tableA = DemoLakehouseGenerator.generate(tmp.resolve("orders_a"))
        val tableB = DemoLakehouseGenerator.generate(tmp.resolve("orders_b"))
        val (service, cs) = newTestService(tmp)
        try {
            service.licenseStatusProvider = { proStatus }

            val inspectCalls = AtomicInteger(0)
            val simBlocked = CountDownLatch(1)
            val simRelease = CountDownLatch(1)

            // Custom TableStorage factory that blocks only on the 2nd storage opening (stats re-hydration during simulatePruning)
            service.inspectWithStorage(
                displayName = "Orders A",
                sourceKey = "custom://orders-a",
                storageFactory = {
                    val callNo = inspectCalls.incrementAndGet()
                    val delegate = LocalFileStorage(tableA)
                    if (callNo == 2) {
                        LatchStorage(delegate, simBlocked, simRelease)
                    } else {
                        delegate
                    }
                },
                preferredFormat = TableFormat.DELTA,
                includeDeltaStatsForPruning = false,
            ).join()
            assertTrue(service.currentState() is InspectionUiState.Ready)

            val stalePruneResult = CompletableFuture<Result<com.lakehouselens.model.PruningResult>>()
            val pruneJob = service.simulatePruningAsync("WHERE event_date = '2026-11-08'") {
                stalePruneResult.complete(it)
            }
            assertTrue(simBlocked.await(5, TimeUnit.SECONDS))

            // Scrub from v9 -> v0 while stats reload is in flight!
            service.scrubToSnapshot(0L)?.join()
            assertEquals(0L, (service.currentState() as InspectionUiState.Ready).bundle.state.currentSnapshotId)

            simRelease.countDown()
            pruneJob.join()

            val pruneRes = stalePruneResult.get(5, TimeUnit.SECONDS)
            assertTrue(pruneRes.isFailure)
            assertTrue(
                pruneRes.exceptionOrNull() is StaleResultException,
                "Expected StaleResultException after snapshot scrub, got ${pruneRes.exceptionOrNull()}",
            )

            // Diff stale-result guard: switch table while diff loads an uncached historical snapshot
            val diffCalls = AtomicInteger(0)
            val diffBlocked = CountDownLatch(1)
            val diffRelease = CountDownLatch(1)
            service.inspectWithStorage(
                displayName = "Orders A Diff",
                sourceKey = "custom://orders-a-diff",
                storageFactory = {
                    val callNo = diffCalls.incrementAndGet()
                    val delegate = LocalFileStorage(tableA)
                    if (callNo == 2) LatchStorage(delegate, diffBlocked, diffRelease) else delegate
                },
                preferredFormat = TableFormat.DELTA,
            ).join()

            val staleDiffResult = CompletableFuture<Result<com.lakehouselens.model.SnapshotDiff>>()
            val diffJob = service.computeSnapshotDiffAsync(2L, 9L) { staleDiffResult.complete(it) }
            assertTrue(diffBlocked.await(5, TimeUnit.SECONDS))

            service.inspectLocalTable(tableB).join()
            diffRelease.countDown()
            diffJob.join()

            val diffRes = staleDiffResult.get(5, TimeUnit.SECONDS)
            assertTrue(diffRes.isFailure)
            assertTrue(
                diffRes.exceptionOrNull() is StaleResultException,
                "Expected StaleResultException after switching tables, got ${diffRes.exceptionOrNull()}",
            )
        } finally {
            cs.cancel()
        }
    }

    @Test
    fun `testS3ConnectionAsync cancels promptly and suppresses callback`(
        @TempDir tmp: Path,
    ) = runBlocking {
        val (service, cs) = newTestService(tmp)
        try {
            val entered = CountDownLatch(1)
            val sawSignalCancelled = AtomicBoolean(false)
            val callbackCalled = AtomicBoolean(false)

            service.s3Probe = { _, signal ->
                entered.countDown()
                val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
                while (!signal.isCancelled() && System.nanoTime() < deadline) {
                    Thread.sleep(10)
                }
                sawSignalCancelled.set(signal.isCancelled())
                signal.throwIfCancelled()
                "unexpected"
            }

            val job = service.testS3ConnectionAsync(S3StorageConfig(bucket = "b")) {
                callbackCalled.set(true)
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            job.cancel()
            job.join()

            assertTrue(sawSignalCancelled.get(), "Expected CancellationSignal to trip on cancel")
            assertFalse(callbackCalled.get(), "Cancelled probe must not invoke completion callback")
        } finally {
            cs.cancel()
        }
    }

    @Test
    fun `simulatePruningAsync and computeSnapshotDiffAsync deliver pre-flight errors via callback without throwing on caller thread`(
        @TempDir tmp: Path,
    ) {
        val (service, cs) = newTestService(tmp)
        try {
            // 1. Free tier -> ProLicenseRequiredException via callback, no synchronous throw
            service.licenseStatusProvider = { freeStatus }
            val freePrune = CompletableFuture<Result<com.lakehouselens.model.PruningResult>>()
            val j1 = service.simulatePruningAsync("WHERE id = 1") { freePrune.complete(it) }
            assertTrue(j1.isCompleted)
            assertTrue(freePrune.get(2, TimeUnit.SECONDS).exceptionOrNull() is ProLicenseRequiredException)

            val freeDiff = CompletableFuture<Result<com.lakehouselens.model.SnapshotDiff>>()
            val j2 = service.computeSnapshotDiffAsync(0L, 1L) { freeDiff.complete(it) }
            assertTrue(j2.isCompleted)
            assertTrue(freeDiff.get(2, TimeUnit.SECONDS).exceptionOrNull() is ProLicenseRequiredException)

            // 2. Pro tier with no inspected table -> IllegalStateException via callback, no synchronous throw
            service.licenseStatusProvider = { proStatus }
            val noTablePrune = CompletableFuture<Result<com.lakehouselens.model.PruningResult>>()
            val j3 = service.simulatePruningAsync("WHERE id = 1") { noTablePrune.complete(it) }
            assertTrue(j3.isCompleted)
            assertTrue(noTablePrune.get(2, TimeUnit.SECONDS).exceptionOrNull() is IllegalStateException)

            val noTableDiff = CompletableFuture<Result<com.lakehouselens.model.SnapshotDiff>>()
            val j4 = service.computeSnapshotDiffAsync(0L, 1L) { noTableDiff.complete(it) }
            assertTrue(j4.isCompleted)
            assertTrue(noTableDiff.get(2, TimeUnit.SECONDS).exceptionOrNull() is IllegalStateException)
        } finally {
            cs.cancel()
        }
    }

    private class LatchStorage(
        private val delegate: LocalFileStorage,
        private val entered: CountDownLatch,
        private val release: CountDownLatch,
    ) : TableStorage {
        private val tripped = AtomicBoolean(false)

        override val rootUri: String get() = delegate.rootUri
        override val scopeKey: String get() = delegate.scopeKey
        override val pathRebaser: PathRebaser get() = delegate.pathRebaser
        override val diskCache: DiskMetadataCache? get() = delegate.diskCache

        private fun waitOnce() {
            if (tripped.compareAndSet(false, true)) {
                entered.countDown()
                release.await(5, TimeUnit.SECONDS)
            }
        }

        override fun withRecordedLocations(recordedLocations: List<String>): TableStorage =
            LatchStorage(delegate.withRecordedLocations(recordedLocations) as LocalFileStorage, entered, release)

        override fun exists(path: String, cancellation: CancellationSignal): Boolean {
            waitOnce()
            return delegate.exists(path, cancellation)
        }

        override fun fileSize(path: String, cancellation: CancellationSignal): Long = delegate.fileSize(path, cancellation)
        override fun list(prefix: String, cancellation: CancellationSignal): List<StorageEntry> {
            waitOnce()
            return delegate.list(prefix, cancellation)
        }

        override fun listLimited(prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry> =
            delegate.listLimited(prefix, maxEntries, cancellation)

        override fun readBytes(path: String, cancellation: CancellationSignal): ByteArray = delegate.readBytes(path, cancellation)
        override fun readRange(path: String, offset: Long, length: Int, cancellation: CancellationSignal): ByteArray =
            delegate.readRange(path, offset, length, cancellation)

        override fun openStream(path: String, cancellation: CancellationSignal): InputStream = delegate.openStream(path, cancellation)
        override fun materializeLocalFile(path: String, cancellation: CancellationSignal): Path = delegate.materializeLocalFile(path, cancellation)
        override fun close() = delegate.close()
    }
}
