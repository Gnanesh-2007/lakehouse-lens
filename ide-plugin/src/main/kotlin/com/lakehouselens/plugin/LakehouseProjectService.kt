package com.lakehouselens.plugin

import com.github.benmanes.caffeine.cache.Cache
import com.github.benmanes.caffeine.cache.Caffeine
import com.intellij.notification.NotificationGroupManager
import com.intellij.notification.NotificationType
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.application.PathManager
import com.intellij.openapi.components.Service
import com.intellij.openapi.project.Project
import com.intellij.platform.ide.progress.TaskCancellation
import com.intellij.platform.ide.progress.withBackgroundProgress
import com.intellij.util.net.ssl.CertificateManager
import com.lakehouselens.diagnostics.DemoLakehouseGenerator
import com.lakehouselens.diagnostics.LakehouseInspectionBundle
import com.lakehouselens.diagnostics.LakehouseInspector
import com.lakehouselens.diagnostics.SnapshotDiffEngine
import com.lakehouselens.iceberg.withContextClassLoader
import com.lakehouselens.model.PruningResult
import com.lakehouselens.model.SnapshotDiff
import com.lakehouselens.model.SnapshotNode
import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.AtomicCancellationSignal
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.DiskMetadataCache
import com.lakehouselens.storage.LocalFileStorage
import com.lakehouselens.storage.OperationCancelledException
import com.lakehouselens.storage.S3AuthMode
import com.lakehouselens.storage.S3CompatibleStorage
import com.lakehouselens.storage.S3StorageConfig
import com.lakehouselens.storage.StorageDetector
import com.lakehouselens.storage.TableStorage
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

sealed interface InspectionUiState {
    data object Idle : InspectionUiState
    data class Loading(val targetLabel: String) : InspectionUiState
    data class Ready(
        val bundle: LakehouseInspectionBundle,
        val license: LicenseStatus,
        val timelineSnapshots: List<SnapshotNode> = bundle.state.snapshots,
        val isScrubbing: Boolean = false,
    ) : InspectionUiState
    data class Failed(val message: String) : InspectionUiState
    data class Cancelled(val targetLabel: String) : InspectionUiState
}

@Service(Service.Level.PROJECT)
class LakehouseProjectService(
    private val project: Project,
    private val cs: CoroutineScope,
) {
    private data class ActiveTableSource(
        val sourceKey: String,
        val displayName: String,
        val requiredFeature: LicenseFeature,
        val preferredFormat: TableFormat?,
        val includeDeltaStatsForPruning: Boolean,
        val storageFactory: () -> TableStorage,
    )

    private val inspector = LakehouseInspector()
    @Volatile
    internal var diskCacheFactory: () -> DiskMetadataCache = {
        DiskMetadataCache(Path.of(PathManager.getSystemPath(), "lakehouse-lens-cache"))
    }
    private val diskCache: DiskMetadataCache by lazy { diskCacheFactory() }
    private val currentUiState = AtomicReference<InspectionUiState>(InspectionUiState.Idle)
    private val listeners = CopyOnWriteArrayList<(InspectionUiState) -> Unit>()
    private val seqLock = Any()
    private val activeInspectionJob = AtomicReference<Job?>(null)
    private val inspectionSeq = AtomicLong(0L)
    private val activeSource = AtomicReference<ActiveTableSource?>(null)
    private val activeTimeline = AtomicReference<List<SnapshotNode>>(emptyList())
    // Bounded by estimated heap footprint (KB), not entry count: one 2M-file bundle outweighs hundreds of small ones.
    private val snapshotCache: Cache<Pair<String, Long>, LakehouseInspectionBundle> =
        Caffeine.newBuilder()
            .maximumWeight(SNAPSHOT_CACHE_BUDGET_KB)
            .weigher<Pair<String, Long>, LakehouseInspectionBundle> { _, b -> BundleWeigher.weightKb(b) }
            .build()
    private val pruningBundleCache: Cache<Pair<String, Long>, LakehouseInspectionBundle> =
        Caffeine.newBuilder()
            .maximumWeight(PRUNING_CACHE_BUDGET_KB)
            .weigher<Pair<String, Long>, LakehouseInspectionBundle> { _, b -> BundleWeigher.weightKb(b) }
            .build()

    @Volatile
    internal var licenseStatusProvider: () -> LicenseStatus = { LicenseGate.currentStatus() }

    @Volatile
    internal var connectionStoreProvider: () -> ConnectionConfigStore = { ConnectionConfigStore.getInstance() }

    @Volatile
    internal var vaultSave: (String, StoredS3Credentials) -> Unit = { id, creds ->
        CredentialVault.saveBlocking(id, creds)
    }

    @Volatile
    internal var vaultLoad: (String, String) -> StoredS3Credentials? = { id, key ->
        CredentialVault.loadBlocking(id, key)
    }

    @Volatile
    internal var vaultClear: (String, String) -> Unit = { id, key ->
        CredentialVault.clearBlocking(id, key)
    }

    @Volatile
    internal var s3Probe: (S3StorageConfig, CancellationSignal) -> String = { cfg, sig ->
        probeS3Default(cfg, sig)
    }

    @Volatile
    internal var backgroundProgressRunner: suspend (String, suspend () -> Any?) -> Any? = { title, block ->
        withBackgroundProgress(
            project = project,
            title = title,
            cancellation = TaskCancellation.cancellable(),
        ) {
            block()
        }
    }

    @Suppress("UNCHECKED_CAST")
    private suspend fun <T> runInBackgroundProgress(title: String, block: suspend () -> T): T =
        backgroundProgressRunner(title) { block() } as T

    fun currentState(): InspectionUiState = currentUiState.get()

    fun checkFeatureAccess(feature: LicenseFeature): Boolean =
        LicenseGate.isFeatureAllowed(feature, licenseStatusProvider())

    fun addListener(listener: (InspectionUiState) -> Unit): () -> Unit {
        listeners += listener
        listener(currentUiState.get())
        return { listeners -= listener }
    }

    fun clearMetadataCache() {
        snapshotCache.invalidateAll()
        pruningBundleCache.invalidateAll()
        cs.launch(Dispatchers.IO) {
            diskCache.clearCache()
            notifyBalloon("Lakehouse Lens", "Cleared local metadata cache.", NotificationType.INFORMATION)
        }
    }

    fun inspectLocalTable(
        tableDir: Path,
        preferredFormat: TableFormat? = null,
        includeDeltaStatsForPruning: Boolean = false,
    ): Job {
        val normalized = tableDir.toAbsolutePath().normalize()
        val label = normalized.fileName?.toString().orEmpty().ifBlank { normalized.toString() }
        val sourceKey = "local://$normalized"
        invalidateSourceCache(sourceKey)
        return inspectWithStorage(
            sourceKey = sourceKey,
            displayName = label,
            requiredFeature = LicenseFeature.LOCAL_INSPECTION,
            storageFactory = { LocalFileStorage(normalized, diskCache = diskCache) },
            preferredFormat = preferredFormat,
            includeDeltaStatsForPruning = includeDeltaStatsForPruning,
        )
    }

    fun loadDemoLakehouse(): Job {
        val demoDir = Path.of(PathManager.getSystemPath(), "lakehouse-lens-demo", "ecommerce_orders")
        val sourceKey = "demo://${demoDir.toAbsolutePath()}"
        invalidateSourceCache(sourceKey)
        return inspectWithStorage(
            sourceKey = sourceKey,
            displayName = "Demo: ecommerce_orders (10 snapshots)",
            requiredFeature = LicenseFeature.DEMO_LAKEHOUSE_GENERATOR,
            storageFactory = {
                DemoLakehouseGenerator.generate(demoDir)
                LocalFileStorage(demoDir, diskCache = diskCache)
            },
            preferredFormat = TableFormat.DELTA,
            includeDeltaStatsForPruning = false,
        )
    }

    fun inspectS3Table(
        displayName: String,
        config: S3StorageConfig,
        preferredFormat: TableFormat? = null,
        targetSnapshotOrVersion: Long? = null,
        includeDeltaStatsForPruning: Boolean = false,
    ): Job {
        val status = licenseStatusProvider()
        LicenseGate.requireFeature(LicenseFeature.SINGLE_REMOTE_CONNECTION, status)
        val sourceKey = "s3://${config.bucket}/${config.prefix.trim('/')}"
        if (targetSnapshotOrVersion == null) {
            invalidateSourceCache(sourceKey)
        }

        return inspectWithStorage(
            sourceKey = sourceKey,
            displayName = displayName,
            requiredFeature = LicenseFeature.SINGLE_REMOTE_CONNECTION,
            storageFactory = {
                S3CompatibleStorage(
                    config = config,
                    diskCache = diskCache,
                    trustManagersProvider = { arrayOf(CertificateManager.getInstance().trustManager) },
                )
            },
            preferredFormat = preferredFormat,
            targetSnapshotOrVersion = targetSnapshotOrVersion,
            includeDeltaStatsForPruning = includeDeltaStatsForPruning,
        )
    }

    /**
     * Scrubs the active table view to any historical [snapshotId] or Delta version cleanly on
     * [Dispatchers.IO], serving instantaneously from the bounded LRU snapshot cache when available.
     * Full snapshot history scrubbing is always unlocked on both Free and Pro tiers.
     */
    fun scrubToSnapshot(snapshotId: Long): Job? {
        val source = activeSource.get() ?: return null
        val timeline = activeTimeline.get()
        val statusSnapshot = licenseStatusProvider()

        val cached = snapshotCache.getIfPresent(source.sourceKey to snapshotId)
        if (cached != null) {
            synchronized(seqLock) {
                val seq = inspectionSeq.incrementAndGet()
                activeInspectionJob.getAndSet(null)?.cancel()
                val fullTimeline = timeline.ifEmpty { cached.state.snapshots }
                publishStateIfCurrent(
                    seq,
                    InspectionUiState.Ready(
                        bundle = cached,
                        license = statusSnapshot,
                        timelineSnapshots = fullTimeline,
                        isScrubbing = false,
                    ),
                )
            }
            return null
        }

        return synchronized(seqLock) {
            val currentReady = currentUiState.get() as? InspectionUiState.Ready
            val mySeq = inspectionSeq.incrementAndGet()
            activeInspectionJob.getAndSet(null)?.cancel()
            if (currentReady != null) {
                publishStateIfCurrent(
                    mySeq,
                    currentReady.copy(
                        timelineSnapshots = timeline.ifEmpty { currentReady.timelineSnapshots },
                        isScrubbing = true,
                    ),
                )
            }

            launchInspectionJob(
                mySeq = mySeq,
                source = source,
                statusSnapshot = statusSnapshot,
                targetSnapshotOrVersion = snapshotId,
                timelineOverride = timeline,
                emitLoadingOnStart = currentReady == null,
            ).also { launched ->
                if (inspectionSeq.get() == mySeq) {
                    activeInspectionJob.set(launched)
                }
            }
        }
    }

    /**
     * Simulates an offline SQL `WHERE` predicate against the currently loaded snapshot on [Dispatchers.IO].
     * For Delta tables inspected without per-file stats, lazily re-hydrates stats into [pruningBundleCache].
     */
    fun simulatePruningAsync(
        whereSql: String,
        onComplete: (Result<PruningResult>) -> Unit,
    ): Job {
        val statusSnapshot = licenseStatusProvider()
        // Never throw on the caller's (EDT) thread: report pre-flight problems through the callback.
        val (source, activeBundle) = runCatching {
            LicenseGate.requireFeature(LicenseFeature.DATA_SKIPPING_SIMULATOR, statusSnapshot)
            val src = activeSource.get()
                ?: error("Inspect a table first before simulating data skipping.")
            val ready = currentUiState.get() as? InspectionUiState.Ready
                ?: error("No ready table snapshot is currently loaded.")
            src to ready.bundle
        }.getOrElse { return failFast(it, onComplete) }
        val snapId = activeBundle.state.currentSnapshotId

        return cs.launch(Dispatchers.IO) {
            try {
                val result = runInBackgroundProgress("Simulating offline data skipping") {
                    runCancellableBlocking(Dispatchers.IO) { signal ->
                        withContextClassLoader(LakehouseProjectService::class.java.classLoader) {
                            val evalBundle = if (activeBundle.state.format == TableFormat.DELTA &&
                                activeBundle.deltaContext?.statsLoaded != true
                            ) {
                                pruningBundleCache.getIfPresent(source.sourceKey to snapId)
                                    ?: source.storageFactory().use { storage ->
                                        inspector.inspect(
                                            storage = storage,
                                            preferredFormat = source.preferredFormat,
                                            targetSnapshotOrVersion = snapId,
                                            includeDeltaStatsForPruning = true,
                                            cancellation = signal,
                                        )
                                    }.also { loaded ->
                                        pruningBundleCache.put(source.sourceKey to snapId, loaded)
                                    }
                            } else {
                                activeBundle
                            }
                            inspector.simulatePruning(evalBundle, whereSql, signal)
                        }
                    }
                }
                if (!isStillCurrent(source.sourceKey, snapId)) {
                    dispatchEdt { onComplete(Result.failure(StaleResultException("simulation"))) }
                } else {
                    dispatchEdt { onComplete(Result.success(result)) }
                }
            } catch (ce: CancellationException) {
                throw ce
            } catch (_: OperationCancelledException) {
                dispatchEdt { onComplete(Result.failure(OperationCancelledException("Data-skipping simulation cancelled."))) }
            } catch (t: Throwable) {
                dispatchEdt { onComplete(Result.failure(t)) }
            }
        }
    }

    /** Computes an exact schema + file/byte/delete diff between any two snapshots on [Dispatchers.IO]. */
    fun computeSnapshotDiffAsync(
        fromSnapshotId: Long,
        toSnapshotId: Long,
        onComplete: (Result<SnapshotDiff>) -> Unit,
    ): Job {
        val statusSnapshot = licenseStatusProvider()
        val source = runCatching {
            LicenseGate.requireFeature(LicenseFeature.SNAPSHOT_DIFF, statusSnapshot)
            activeSource.get() ?: error("Inspect a table first before diffing snapshots.")
        }.getOrElse { return failFast(it, onComplete) }

        return cs.launch(Dispatchers.IO) {
            try {
                val diff = runInBackgroundProgress("Diffing snapshot $fromSnapshotId -> $toSnapshotId") {
                    runCancellableBlocking(Dispatchers.IO) { signal ->
                        withContextClassLoader(LakehouseProjectService::class.java.classLoader) {
                            fun loadBundle(targetId: Long): LakehouseInspectionBundle {
                                snapshotCache.getIfPresent(source.sourceKey to targetId)?.let { return it }
                                return source.storageFactory().use { storage ->
                                    inspector.inspect(
                                        storage = storage,
                                        preferredFormat = source.preferredFormat,
                                        targetSnapshotOrVersion = targetId,
                                        includeDeltaStatsForPruning = source.includeDeltaStatsForPruning,
                                        cancellation = signal,
                                    )
                                }.also { loaded ->
                                    snapshotCache.put(source.sourceKey to targetId, loaded)
                                }
                            }
                            val fromBundle = loadBundle(fromSnapshotId)
                            val toBundle = if (toSnapshotId == fromSnapshotId) fromBundle else loadBundle(toSnapshotId)
                            SnapshotDiffEngine.diff(fromBundle.state, toBundle.state, summaryOnly = false)
                        }
                    }
                }
                if (!isStillCurrent(source.sourceKey, snapshotId = null)) {
                    dispatchEdt { onComplete(Result.failure(StaleResultException("diff"))) }
                } else {
                    dispatchEdt { onComplete(Result.success(diff)) }
                }
            } catch (ce: CancellationException) {
                throw ce
            } catch (_: OperationCancelledException) {
                dispatchEdt { onComplete(Result.failure(OperationCancelledException("Snapshot diff cancelled."))) }
            } catch (t: Throwable) {
                dispatchEdt { onComplete(Result.failure(t)) }
            }
        }
    }

    /** Inspects a saved local or remote [ConnectionProfile], loading PasswordSafe secrets off-EDT. */
    fun inspectConnectionProfile(
        profile: ConnectionProfile,
        transientSecret: StoredS3Credentials? = null,
    ): Job {
        val preferred = parsePreferredFormat(profile.preferredFormat)
        if (profile.kind == ConnectionKind.LOCAL) {
            return inspectLocalTable(Path.of(profile.localPath), preferredFormat = preferred)
        }
        val statusSnapshot = licenseStatusProvider()
        LicenseGate.requireFeature(LicenseFeature.SINGLE_REMOTE_CONNECTION, statusSnapshot)
        val displayName = profile.displayName.ifBlank { profile.bucket }

        val mySeq: Long
        synchronized(seqLock) {
            // Claim an inspection slot and cancel any prior run before slow credential lookup.
            mySeq = inspectionSeq.incrementAndGet()
            activeInspectionJob.getAndSet(null)?.cancel()
            publishStateIfCurrent(mySeq, InspectionUiState.Loading(displayName))
        }

        val launched = cs.launch(Dispatchers.IO) {
            try {
                val secret = transientSecret ?: if (
                    profile.authMode.equals("STATIC_KEYS", ignoreCase = true) &&
                    profile.id.isNotBlank() &&
                    profile.accessKeyId.isNotBlank()
                ) {
                    vaultLoad(profile.id, profile.accessKeyId)
                } else {
                    null
                }
                val s3Config = toS3Config(profile, secret)
                val sourceKey = "s3://${s3Config.bucket}/${s3Config.prefix.trim('/')}"
                val source = ActiveTableSource(
                    sourceKey = sourceKey,
                    displayName = displayName,
                    requiredFeature = LicenseFeature.SINGLE_REMOTE_CONNECTION,
                    preferredFormat = preferred,
                    includeDeltaStatsForPruning = false,
                    storageFactory = {
                        S3CompatibleStorage(
                            config = s3Config,
                            diskCache = diskCache,
                            trustManagersProvider = { arrayOf(CertificateManager.getInstance().trustManager) },
                        )
                    },
                )
                val handedOffSeq: Long
                synchronized(seqLock) {
                    if (inspectionSeq.get() != mySeq) {
                        return@launch
                    }
                    // Hand off cleanly into a fresh sequence slot for the inspection job itself
                    // so neither concurrent starters nor activeInspectionJob cancellation collide.
                    handedOffSeq = inspectionSeq.incrementAndGet()
                    invalidateSourceCache(sourceKey)
                    activeSource.set(source)
                    activeTimeline.set(emptyList())
                    val childJob = launchInspectionJob(
                        mySeq = handedOffSeq,
                        source = source,
                        statusSnapshot = statusSnapshot,
                        targetSnapshotOrVersion = null,
                        timelineOverride = emptyList(),
                        emitLoadingOnStart = false,
                    )
                    activeInspectionJob.set(childJob)
                }
            } catch (ce: CancellationException) {
                publishStateIfCurrent(mySeq, InspectionUiState.Cancelled(displayName))
                throw ce
            } catch (t: Throwable) {
                val msg = t.message ?: t::class.java.simpleName
                if (publishStateIfCurrent(mySeq, InspectionUiState.Failed("Failed to open ${profile.displayName}: $msg"))) {
                    notifyBalloon("Lakehouse Lens", msg, NotificationType.ERROR)
                }
            }
        }
        synchronized(seqLock) {
            if (inspectionSeq.get() == mySeq) {
                activeInspectionJob.set(launched)
            } else {
                launched.cancel()
            }
        }
        return launched
    }

    /** Probes S3/R2/S3-compatible connectivity and table markers off-EDT without altering current UI state. */
    fun testS3ConnectionAsync(
        config: S3StorageConfig,
        onComplete: (Result<String>) -> Unit,
    ): Job = cs.launch(Dispatchers.IO) {
        try {
            val detectedMsg = runCancellableBlocking(Dispatchers.IO) { signal ->
                withContextClassLoader(LakehouseProjectService::class.java.classLoader) {
                    s3Probe(config, signal)
                }
            }
            dispatchEdt { onComplete(Result.success(detectedMsg)) }
        } catch (ce: CancellationException) {
            throw ce
        } catch (_: OperationCancelledException) {
            // Cancelled by the caller (dialog closed or a newer probe started): nobody is waiting for a result.
        } catch (t: Throwable) {
            dispatchEdt { onComplete(Result.failure(t)) }
        }
    }

    private fun probeS3Default(config: S3StorageConfig, signal: CancellationSignal): String =
        S3CompatibleStorage(
            config = config,
            diskCache = null,
            trustManagersProvider = { arrayOf(CertificateManager.getInstance().trustManager) },
        ).use { storage ->
            val detected = StorageDetector.detect(storage, signal)
            when {
                detected.isUniForm -> "Connected! Detected UniForm (Delta + Iceberg) at ${config.rootUri()}"
                detected.hasDelta -> "Connected! Detected Delta Lake table at ${config.rootUri()}"
                detected.hasIceberg -> "Connected! Detected Apache Iceberg table at ${config.rootUri()}"
                else -> "Reachable at ${config.rootUri()}, but neither metadata/ nor _delta_log/ markers were found."
            }
        }

    /**
     * Enforces Free-tier connection limits ([ConnectionConfigStore.upsertProfileGuarded]) and persists
     * optional static credentials to [CredentialVault] strictly off-EDT.
     */
    fun saveRemoteProfileAsync(
        profile: ConnectionProfile,
        secret: StoredS3Credentials?,
        onComplete: (Result<ConnectionProfile>) -> Unit,
    ): Job = cs.launch(Dispatchers.IO) {
        try {
            val store = connectionStoreProvider()
            val status = licenseStatusProvider()
            val resolvedId = profile.id.ifBlank { UUID.randomUUID().toString() }
            val toSave = profile.copy(
                id = resolvedId,
                lastOpenedEpochMs = System.currentTimeMillis(),
            )
            val previous = store.listProfiles().firstOrNull { it.id == resolvedId }
            val isNewProfile = previous == null
            // Limit check first (nothing persisted), then secret, then profile; undo the secret if the profile fails.
            store.assertCanSave(toSave, status)
            val hasSecret = secret != null && toSave.authMode.equals("STATIC_KEYS", ignoreCase = true)
            if (hasSecret) {
                vaultSave(resolvedId, secret!!)
            }
            try {
                store.upsertProfileGuarded(toSave, status)
            } catch (t: Throwable) {
                if (hasSecret && isNewProfile) {
                    runCatching { vaultClear(resolvedId, secret!!.accessKeyId) }
                }
                throw t
            }
            staleVaultAccessKey(previous, toSave)?.let { oldKey ->
                runCatching { vaultClear(resolvedId, oldKey) }
            }
            dispatchEdt { onComplete(Result.success(toSave)) }
        } catch (ce: CancellationException) {
            throw ce
        } catch (t: Throwable) {
            dispatchEdt { onComplete(Result.failure(t)) }
        }
    }

    fun removeSavedProfileAsync(profile: ConnectionProfile, onComplete: () -> Unit = {}): Job = cs.launch(Dispatchers.IO) {
        if (profile.id.isNotBlank()) {
            if (profile.accessKeyId.isNotBlank()) {
                runCatching { vaultClear(profile.id, profile.accessKeyId) }
            }
            connectionStoreProvider().removeProfile(profile.id)
        }
        dispatchEdt { onComplete() }
    }

    fun inspectWithStorage(
        displayName: String,
        requiredFeature: LicenseFeature = LicenseFeature.LOCAL_INSPECTION,
        storageFactory: () -> TableStorage,
        preferredFormat: TableFormat? = null,
        targetSnapshotOrVersion: Long? = null,
        includeDeltaStatsForPruning: Boolean = false,
        sourceKey: String = "custom://$displayName",
    ): Job {
        val statusSnapshot = licenseStatusProvider()
        LicenseGate.requireFeature(requiredFeature, statusSnapshot)

        val source = ActiveTableSource(
            sourceKey = sourceKey,
            displayName = displayName,
            requiredFeature = requiredFeature,
            preferredFormat = preferredFormat,
            includeDeltaStatsForPruning = includeDeltaStatsForPruning,
            storageFactory = storageFactory,
        )
        return synchronized(seqLock) {
            val mySeq = inspectionSeq.incrementAndGet()
            activeInspectionJob.getAndSet(null)?.cancel()
            activeSource.set(source)
            if (targetSnapshotOrVersion == null) {
                activeTimeline.set(emptyList())
            }
            launchInspectionJob(
                mySeq = mySeq,
                source = source,
                statusSnapshot = statusSnapshot,
                targetSnapshotOrVersion = targetSnapshotOrVersion,
                timelineOverride = activeTimeline.get(),
                emitLoadingOnStart = true,
            ).also { launched ->
                if (inspectionSeq.get() == mySeq) {
                    activeInspectionJob.set(launched)
                }
            }
        }
    }

    private fun launchInspectionJob(
        mySeq: Long,
        source: ActiveTableSource,
        statusSnapshot: LicenseStatus,
        targetSnapshotOrVersion: Long?,
        timelineOverride: List<SnapshotNode>,
        emitLoadingOnStart: Boolean,
    ): Job {
        if (emitLoadingOnStart) {
            publishStateIfCurrent(mySeq, InspectionUiState.Loading(source.displayName))
        }
        val launched = cs.launch(Dispatchers.IO) {
            try {
                val progressTitle = if (targetSnapshotOrVersion != null) {
                    "Loading snapshot $targetSnapshotOrVersion for ${source.displayName}"
                } else {
                    "Inspecting lakehouse table: ${source.displayName}"
                }
                val bundle = runInBackgroundProgress(progressTitle) {
                    runCancellableBlocking(Dispatchers.IO) { signal ->
                        withContextClassLoader(LakehouseProjectService::class.java.classLoader) {
                            source.storageFactory().use { storage ->
                                inspector.inspect(
                                    storage = storage,
                                    preferredFormat = source.preferredFormat,
                                    targetSnapshotOrVersion = targetSnapshotOrVersion,
                                    includeDeltaStatsForPruning = source.includeDeltaStatsForPruning,
                                    cancellation = signal,
                                )
                            }
                        }
                    }
                }
                snapshotCache.put(source.sourceKey to bundle.state.currentSnapshotId, bundle)
                val fullTimeline = if (targetSnapshotOrVersion == null || timelineOverride.isEmpty()) {
                    bundle.state.snapshots.also { activeTimeline.set(it) }
                } else {
                    timelineOverride
                }
                publishStateIfCurrent(
                    mySeq,
                    InspectionUiState.Ready(
                        bundle = bundle,
                        license = statusSnapshot,
                        timelineSnapshots = fullTimeline,
                        isScrubbing = false,
                    ),
                )
            } catch (ce: CancellationException) {
                publishStateIfCurrent(mySeq, InspectionUiState.Cancelled(source.displayName))
                throw ce
            } catch (_: OperationCancelledException) {
                publishStateIfCurrent(mySeq, InspectionUiState.Cancelled(source.displayName))
            } catch (t: Throwable) {
                val msg = t.message ?: t::class.java.simpleName
                if (publishStateIfCurrent(mySeq, InspectionUiState.Failed("Inspection failed for ${source.displayName}: $msg"))) {
                    notifyBalloon("Lakehouse Lens", msg, NotificationType.ERROR)
                }
            }
        }
        activeInspectionJob.compareAndSet(null, launched)
        if (inspectionSeq.get() != mySeq) {
            launched.cancel()
        }
        return launched
    }

    private fun invalidateSourceCache(sourceKey: String) {
        val toDrop = snapshotCache.asMap().keys.filter { it.first == sourceKey }
        snapshotCache.invalidateAll(toDrop)
        val pruneDrop = pruningBundleCache.asMap().keys.filter { it.first == sourceKey }
        pruningBundleCache.invalidateAll(pruneDrop)
    }

    /**
     * True while the table the work was started for is still the one on screen (and, when
     * [snapshotId] is given, still showing that snapshot). Used to drop results of superseded runs.
     */
    private fun isStillCurrent(sourceKey: String, snapshotId: Long?): Boolean {
        if (activeSource.get()?.sourceKey != sourceKey) return false
        if (snapshotId == null) return true
        val ready = currentUiState.get() as? InspectionUiState.Ready ?: return false
        return ready.bundle.state.currentSnapshotId == snapshotId
    }

    private fun <T> failFast(t: Throwable, onComplete: (Result<T>) -> Unit): Job {
        dispatchEdt { onComplete(Result.failure(t)) }
        return Job().also { it.complete() }
    }

    private fun parsePreferredFormat(raw: String): TableFormat? = when (raw.trim().uppercase()) {
        "DELTA" -> TableFormat.DELTA
        "ICEBERG" -> TableFormat.ICEBERG
        else -> null
    }

    private fun dispatchEdt(block: () -> Unit) {
        val app = ApplicationManager.getApplication()
        if (app != null && !app.isDispatchThread) {
            app.invokeLater(block)
        } else {
            block()
        }
    }

    private fun publishStateIfCurrent(seq: Long, state: InspectionUiState): Boolean {
        if (inspectionSeq.get() != seq) return false
        publishState(state)
        return true
    }

    private fun publishState(state: InspectionUiState) {
        currentUiState.set(state)
        val app = ApplicationManager.getApplication()
        if (app != null && !app.isDispatchThread) {
            app.invokeLater {
                listeners.forEach { it(state) }
            }
        } else {
            listeners.forEach { it(state) }
        }
    }

    private fun notifyBalloon(title: String, content: String, type: NotificationType) {
        val app = ApplicationManager.getApplication() ?: return
        app.invokeLater {
            if (!project.isDisposed) {
                NotificationGroupManager.getInstance()
                    .getNotificationGroup("Lakehouse Lens")
                    .createNotification(title, content, type)
                    .notify(project)
            }
        }
    }

    companion object {
        /**
         * The access key id whose PasswordSafe entry became orphaned by saving [updated] over [previous]
         * (key rotated, or the profile no longer uses static keys), or null when nothing is orphaned.
         */
        internal fun staleVaultAccessKey(previous: ConnectionProfile?, updated: ConnectionProfile): String? {
            if (previous == null) return null
            if (!previous.authMode.equals("STATIC_KEYS", ignoreCase = true)) return null
            val oldKey = previous.accessKeyId.trim()
            if (oldKey.isEmpty()) return null
            val stillUsed = updated.authMode.equals("STATIC_KEYS", ignoreCase = true) &&
                updated.accessKeyId.trim() == oldKey
            return if (stillUsed) null else oldKey
        }

        const val SNAPSHOT_CACHE_BUDGET_KB: Long = 160L * 1024
        const val PRUNING_CACHE_BUDGET_KB: Long = 128L * 1024

        fun getInstance(project: Project): LakehouseProjectService =
            project.getService(LakehouseProjectService::class.java)

        /**
         * Strict auth-mode parsing. A blank value means the explicit default chain; anything else
         * unrecognised is rejected instead of silently falling back to ambient AWS credentials.
         */
        fun parseAuthMode(raw: String): S3AuthMode {
            val name = raw.trim().ifBlank { "DEFAULT_CHAIN" }
            return S3AuthMode.entries.firstOrNull { it.name.equals(name, ignoreCase = true) }
                ?: throw IllegalArgumentException(
                    "Unknown authentication mode '$name'. Edit the connection and choose one of: " +
                        S3AuthMode.entries.joinToString { it.name },
                )
        }

        fun toS3Config(profile: ConnectionProfile, creds: StoredS3Credentials? = null): S3StorageConfig {
            val mode = parseAuthMode(profile.authMode)
            return S3StorageConfig(
                bucket = profile.bucket.trim(),
                prefix = profile.prefix.trim().trim('/'),
                region = profile.region.trim().ifBlank { if (profile.kind == ConnectionKind.R2) "auto" else "us-east-1" },
                endpoint = profile.endpoint.trim().ifBlank { null },
                forcePathStyle = profile.forcePathStyle,
                authMode = mode,
                profileName = profile.awsProfileName.trim().ifBlank { null },
                accessKeyId = (creds?.accessKeyId ?: profile.accessKeyId).trim().ifBlank { null },
                secretAccessKey = creds?.secretAccessKey,
                sessionToken = creds?.sessionToken?.trim()?.ifBlank { null },
            )
        }

        /**
         * Bridges structured coroutine cancellation immediately to [CancellationSignal] even while
         * [block] is executing blocking I/O on [dispatcher]. A watcher child coroutine waits via
         * `awaitCancellation()` and trips [AtomicCancellationSignal.cancel] synchronously on cancel.
         */
        internal suspend fun <T> runCancellableBlocking(
            dispatcher: CoroutineDispatcher = Dispatchers.IO,
            block: (CancellationSignal) -> T,
        ): T = coroutineScope {
            val signal = AtomicCancellationSignal()
            val watcher = launch(Dispatchers.Unconfined) {
                try {
                    awaitCancellation()
                } finally {
                    signal.cancel()
                }
            }
            try {
                withContext(dispatcher) {
                    block(signal)
                }
            } catch (oce: OperationCancelledException) {
                currentCoroutineContext().ensureActive()
                throw oce
            } finally {
                watcher.cancel()
            }
        }
    }
}

/** The table or snapshot changed while a background simulation/diff ran, so its result no longer applies. */
class StaleResultException(what: String) :
    RuntimeException("The table or snapshot changed while the $what was running. Run it again for the current view.")

/**
 * Conservative per-bundle heap estimate (KB) used to bound the inspection caches. Counts the
 * struct-of-arrays file store, path strings, heatmap tiles, and, for Delta, hydrated per-file stats.
 */
internal object BundleWeigher {
    private const val BASE_KB = 16L
    // Calibrated against empirical 25k-file Delta JVM MemoryMXBean retained heap (~121 B/stored + ~710 B/active).
    internal const val BYTES_PER_STORED_FILE = 180L
    internal const val BYTES_PER_DELTA_ACTIVE_FILE = 520L
    internal const val BYTES_PER_DELTA_INLINE_STATS = 360L
    internal const val BYTES_PER_STATS_FILE = 420L
    internal const val BYTES_PER_ICEBERG_BOUNDS_ENTRY = 320L
    internal const val BYTES_PER_HEATMAP_ITEM = 160L
    internal const val BYTES_PER_DENSITY_CELL = 128L

    fun weightKb(bundle: LakehouseInspectionBundle): Int {
        val storedFiles = bundle.state.files.storedCount.toLong()
        val deltaCtx = bundle.deltaContext
        val deltaActiveCount = deltaCtx?.activeFiles?.size?.toLong() ?: 0L
        val icebergBoundsCount = bundle.icebergContext?.recordedBoundsByFile?.size?.toLong() ?: 0L

        var bytes = storedFiles * BYTES_PER_STORED_FILE
        bytes += deltaActiveCount * BYTES_PER_DELTA_ACTIVE_FILE
        if (deltaCtx != null) {
            val statsTargets = deltaActiveCount.coerceAtLeast(storedFiles)
            val hasInlineStats = deltaCtx.activeFiles.values.firstOrNull()?.statsJson != null
            if (deltaCtx.statsLoaded) {
                bytes += statsTargets * BYTES_PER_STATS_FILE
            } else if (hasInlineStats) {
                bytes += statsTargets * BYTES_PER_DELTA_INLINE_STATS
            }
        }
        bytes += icebergBoundsCount * BYTES_PER_ICEBERG_BOUNDS_ENTRY
        bytes += bundle.heatmapFrame.items.size * BYTES_PER_HEATMAP_ITEM
        bytes += bundle.heatmapFrame.densityCells.size * BYTES_PER_DENSITY_CELL
        bytes += bundle.state.snapshots.size * 400L
        return (BASE_KB + bytes / 1024).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
    }
}
