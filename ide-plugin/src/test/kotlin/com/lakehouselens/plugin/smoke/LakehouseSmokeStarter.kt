package com.lakehouselens.plugin.smoke

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.benmanes.caffeine.cache.Caffeine
import com.intellij.openapi.application.ApplicationInfo
import com.intellij.openapi.application.ModernApplicationStarter
import com.intellij.openapi.diagnostic.Logger
import com.intellij.ui.LicensingFacade
import com.lakehouselens.diagnostics.DemoLakehouseGenerator
import com.lakehouselens.diagnostics.LakehouseInspector
import com.lakehouselens.diagnostics.SnapshotDiffEngine
import com.lakehouselens.diagnostics.SqlEngineTarget
import com.lakehouselens.iceberg.withContextClassLoader
import com.lakehouselens.model.SchemaChangeType
import com.lakehouselens.model.TableFormat
import com.lakehouselens.plugin.LakehouseProjectService
import com.lakehouselens.plugin.LicenseFeature
import com.lakehouselens.plugin.LicenseGate
import com.lakehouselens.plugin.PluginEdition
import com.lakehouselens.plugin.ui.DataSkippingSimulatorPanel
import com.lakehouselens.plugin.ui.FileLayoutHeatmapPanel
import com.lakehouselens.plugin.ui.HealthSummaryStrip
import com.lakehouselens.plugin.ui.MaintenanceSqlPanel
import com.lakehouselens.plugin.ui.RemoteConnectionDialog
import com.lakehouselens.plugin.ui.SnapshotLineageDiffPanel
import com.lakehouselens.plugin.ui.TimeScrubControlsBar
import com.lakehouselens.storage.LocalFileStorage
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import org.apache.commons.compress.compressors.CompressorStreamFactory
import java.awt.image.BufferedImage
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import javax.swing.SwingUtilities
import kotlin.system.exitProcess

/**
 * Headless smoke-harness `ModernApplicationStarter` packaged strictly into an external companion
 * test plugin (`com.lakehouselens.smoke`, NOT into the shipped `ide-plugin` distribution ZIP) so
 * the shipped Marketplace artifact has zero `@ApiStatus.Internal` usages while live `IC-243` and
 * `IU-262` smoke runs still exercise the unmodified production ZIP under its real `PluginClassLoader`.
 */
@Suppress("UnstableApiUsage")
class LakehouseSmokeStarter : ModernApplicationStarter() {

    private val log = Logger.getInstance(LakehouseSmokeStarter::class.java)

    override val isHeadless: Boolean get() = true

    override suspend fun start(args: List<String>) {
        var outFile: Path? = null
        val tableArgs = ArrayList<String>()
        for (arg in args.drop(1)) {
            if (arg.startsWith("--out=")) {
                outFile = Path.of(arg.removePrefix("--out="))
            } else {
                tableArgs += arg
            }
        }

        val lines = ArrayList<String>()
        fun emit(line: String) {
            lines += line
            println(line)
            log.info("[LakehouseSmokeStarter] $line")
        }

        try {
            val appInfo = ApplicationInfo.getInstance()
            val inputArgs = ManagementFactory.getRuntimeMXBean().inputArguments
            val hasNativeAccess = inputArgs.any { it.contains("--enable-native-access") }
            emit(
                "IDE_RUNTIME: fullVersion=${appInfo.fullVersion}, build=${appInfo.build.asString()}, " +
                    "vm=${System.getProperty("java.vm.name")} ${System.getProperty("java.vm.version")}, " +
                    "vendor=${System.getProperty("java.vm.vendor")}, ideNativeAccessFlag=$hasNativeAccess",
            )
            check(inputArgs.none { it.contains("--enable-preview") }) {
                "Unexpected --enable-preview flag: $inputArgs"
            }

            // Inspect Lakehouse Lens's OWN PluginClassLoader directly
            val smokeCl = LakehouseSmokeStarter::class.java.classLoader
            val pluginCl = LakehouseProjectService::class.java.classLoader
            check(pluginCl.toString().contains("com.lakehouselens.plugin")) {
                "Expected Lakehouse Lens PluginClassLoader, got: $pluginCl"
            }
            val jacksonCl = Class.forName("com.fasterxml.jackson.databind.ObjectMapper", false, pluginCl).classLoader
            val caffeineCl = Class.forName("com.github.benmanes.caffeine.cache.Caffeine", false, pluginCl).classLoader
            val commonsCl = Class.forName(
                "org.apache.commons.compress.compressors.CompressorStreamFactory",
                false,
                pluginCl,
            ).classLoader
            val icebergCl = Class.forName("com.lakehouselens.iceberg.IcebergInspector", false, pluginCl).classLoader
            val deltaCl = Class.forName("com.lakehouselens.delta.DeltaInspector", false, pluginCl).classLoader
            val hardwoodCl = Class.forName("dev.hardwood.reader.ParquetFileReader", false, pluginCl).classLoader
            check(
                jacksonCl == pluginCl &&
                    caffeineCl == pluginCl &&
                    commonsCl == pluginCl &&
                    icebergCl == pluginCl &&
                    deltaCl == pluginCl &&
                    hardwoodCl == pluginCl,
            ) {
                "Platform or foreign classloader shadowed plugin dependencies: " +
                    "plugin=$pluginCl, jackson=$jacksonCl, caffeine=$caffeineCl, commons=$commonsCl, " +
                    "iceberg=$icebergCl, delta=$deltaCl, hardwood=$hardwoodCl"
            }
            emit(
                "CLASSLOADERS: smoke=$smokeCl | plugin=$pluginCl | jackson=$jacksonCl | caffeine=$caffeineCl | " +
                    "commons=$commonsCl | iceberg=$icebergCl | delta=$deltaCl | hardwood=$hardwoodCl",
            )

            // Exercise Jackson, Caffeine, Commons-Compress interoperability on live IDE classpath
            withContextClassLoader(pluginCl) {
                val mapper = ObjectMapper()
                val parsed = mapper.readTree("""{"probe":"ok"}""")
                check(parsed.path("probe").asText() == "ok")
                val cache = Caffeine.newBuilder().maximumSize(8).build<String, String>()
                cache.put("k", "v")
                check(cache.getIfPresent("k") == "v")
                check(CompressorStreamFactory().inputStreamCompressorNames.isNotEmpty())
            }

            // Exercise default Free Edition + Freemium cryptographic gate + LicensingFacade in real IDE
            val facade = LicensingFacade.getInstance()
            val licenseStatus = LicenseGate.currentStatus(facade = facade)
            check(licenseStatus.isFreeEdition && licenseStatus.isProActive)
            check(LicenseGate.isFeatureAllowed(LicenseFeature.TIME_SCRUB_HEATMAP, licenseStatus))
            check(LicenseGate.isFeatureAllowed(LicenseFeature.SINGLE_REMOTE_CONNECTION, licenseStatus))
            check(LicenseGate.isFeatureAllowed(LicenseFeature.FINOPS_DOLLAR_ESTIMATES, licenseStatus))
            check(LicenseGate.isFeatureAllowed(LicenseFeature.DATA_SKIPPING_SIMULATOR, licenseStatus))
            val freemiumGated = LicenseGate.currentStatus(facade = facade, edition = PluginEdition.FREEMIUM)
            check(!freemiumGated.isProActive)
            check(!LicenseGate.isFeatureAllowed(LicenseFeature.FINOPS_DOLLAR_ESTIMATES, freemiumGated))
            emit("LICENSE_CHECK: facadePresent=${facade != null}, edition=${LicenseGate.configuredEdition()}, isFreeEdition=${licenseStatus.isFreeEdition}, isProActive=${licenseStatus.isProActive}, detail=${licenseStatus.detail}")

            // Exercise coroutine blocking cancellation live inside IntelliJ's coroutine framework
            val cancelSignalTripped = AtomicBoolean(false)
            coroutineScope {
                val entered = CountDownLatch(1)
                val job = launch(Dispatchers.Default) {
                    try {
                        LakehouseProjectService.runCancellableBlocking(Dispatchers.IO) { signal ->
                            entered.countDown()
                            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
                            while (!signal.isCancelled() && System.nanoTime() < deadline) {
                                Thread.sleep(10)
                            }
                            cancelSignalTripped.set(signal.isCancelled())
                            signal.throwIfCancelled()
                        }
                    } catch (ce: CancellationException) {
                        throw ce
                    }
                }
                check(entered.await(5, TimeUnit.SECONDS))
                Thread.sleep(30)
                job.cancelAndJoin()
            }
            check(cancelSignalTripped.get()) { "runCancellableBlocking failed to trip signal in live IDE!" }
            emit("LIVE_IDE_CANCEL_CHECK: passed=true")

            // Inspect all requested fixture tables using real plugin ClassLoader guard + verify calibration
            val inspector = LakehouseInspector()
            for (rawPath in tableArgs) {
                val tblPath = Path.of(rawPath)
                val bundle = withContextClassLoader(pluginCl) {
                    LocalFileStorage(tblPath).use { storage ->
                        inspector.inspect(storage, includeDeltaStatsForPruning = true)
                    }
                }
                val state = bundle.state
                check(bundle.healthReport.healthScore >= 95 && bundle.healthReport.isBelowMinimumScale) {
                    "Expected calibrated dev-scale health >= 95 for ${state.tableId}, got ${bundle.healthReport.healthScore}"
                }
                val filterSql = if (state.format == TableFormat.ICEBERG) {
                    "WHERE event_date = '2026-11-01' AND customer_id = 42"
                } else {
                    "WHERE id = 2 OR customer_id = 42 OR order_id = 102"
                }
                val prune = inspector.simulatePruning(bundle, filterSql)
                emit(
                    "CLI_INSPECT_OK: table=${state.tableId}, format=${state.format}, " +
                        "files=${state.files.totalObservedDataFiles}, bytes=${state.files.totalObservedDataBytes}, " +
                        "records=${state.files.totalObservedRecords}, health=${bundle.healthReport.healthScore}, " +
                        "devScale=${bundle.healthReport.isBelowMinimumScale}, pruned=${prune.skippedFiles}/${prune.totalFiles}",
                )
            }

            // Exercise DemoLakehouseGenerator + offscreen EDT Heatmap/Strip painting live inside IDE runtime
            val demoTmp = Files.createTempDirectory("lh-smoke-demo")
            try {
                val demoDir = DemoLakehouseGenerator.generate(demoTmp.resolve("ecommerce_orders"))
                val d0 = withContextClassLoader(pluginCl) {
                    LocalFileStorage(demoDir).use { inspector.inspect(it, TableFormat.DELTA, targetSnapshotOrVersion = 0L) }
                }
                val d5 = withContextClassLoader(pluginCl) {
                    LocalFileStorage(demoDir).use {
                        inspector.inspect(it, TableFormat.DELTA, targetSnapshotOrVersion = 5L, includeDeltaStatsForPruning = true)
                    }
                }
                val d7 = withContextClassLoader(pluginCl) {
                    LocalFileStorage(demoDir).use { inspector.inspect(it, TableFormat.DELTA, targetSnapshotOrVersion = 7L) }
                }
                val d9 = withContextClassLoader(pluginCl) {
                    LocalFileStorage(demoDir).use { inspector.inspect(it, TableFormat.DELTA) }
                }
                check(d0.healthReport.healthScore >= 95) { "Demo v0 expected >=95, got ${d0.healthReport.healthScore}" }
                check(d5.healthReport.healthScore < 50) { "Demo v5 expected <50, got ${d5.healthReport.healthScore}" }
                check(d7.healthReport.healthScore >= 95) { "Demo v7 expected >=95, got ${d7.healthReport.healthScore}" }
                check(d9.state.snapshots.size == 10) { "Demo v9 expected 10 snapshots, got ${d9.state.snapshots.size}" }

                val slice2Prune = withContextClassLoader(pluginCl) {
                    inspector.simulatePruning(d5, "WHERE event_date = '2026-11-08' AND customer_id = 42")
                }
                val slice2Diff = SnapshotDiffEngine.diff(d0.state, d5.state, summaryOnly = false)
                check(slice2Diff.schemaDiffs.any { it.changeType == SchemaChangeType.ADDED && it.fieldPath == "promo_channel" })
                check(RemoteConnectionDialog.parseS3Uri("s3://lakehouse-prod/analytics/orders") == ("lakehouse-prod" to "analytics/orders"))

                var paintedTiles = 0
                var sqlChars = 0
                SwingUtilities.invokeAndWait {
                    val strip = HealthSummaryStrip {}
                    val panel = FileLayoutHeatmapPanel {}
                    val scrub = TimeScrubControlsBar {}
                    strip.update(d5.healthReport, isProActive = false)
                    panel.setFrame(d5.heatmapFrame)
                    scrub.updateTimeline(d9.state.snapshots, d5.state.currentSnapshotId, d5.state.files.totalObservedDataFiles, d5.state.files.totalObservedDataBytes, d5.healthReport.healthScore, false)
                    panel.setSize(1000, panel.preferredSize.height.coerceAtLeast(300))
                    val img = BufferedImage(1000, 300, BufferedImage.TYPE_INT_ARGB)
                    val g2 = img.createGraphics()
                    try {
                        panel.paint(g2)
                    } finally {
                        g2.dispose()
                    }
                    scrub.dispose()
                    paintedTiles = d5.heatmapFrame.items.size

                    // Exercise Slice 2 panels in Free and Pro modes + paint offscreen on live IDE EDT
                    val simPanel = DataSkippingSimulatorPanel()
                    simPanel.updateContext(d5, isProActive = true)
                    simPanel.showResult(slice2Prune)
                    val diffPanel = SnapshotLineageDiffPanel()
                    diffPanel.updateContext(d9, d9.state.snapshots, isProActive = true)
                    diffPanel.showDiff(slice2Diff)
                    val sqlPanel = MaintenanceSqlPanel()
                    sqlPanel.updateContext(d5, isProActive = true)
                    sqlPanel.selectEngine(SqlEngineTarget.SPARK_SQL)
                    sqlChars = sqlPanel.displayedSqlText().length
                    check(sqlChars > 0)

                    for (sliceComp in listOf(simPanel, diffPanel, sqlPanel)) {
                        sliceComp.setSize(1000, 500)
                        fun layoutAll(c: java.awt.Container) {
                            c.doLayout()
                            for (ch in c.components) if (ch is java.awt.Container) layoutAll(ch)
                        }
                        layoutAll(sliceComp)
                        layoutAll(sliceComp)
                        val sImg = BufferedImage(1000, 500, BufferedImage.TYPE_INT_ARGB)
                        val sg = sImg.createGraphics()
                        try {
                            sliceComp.paint(sg)
                        } finally {
                            sg.dispose()
                        }
                    }
                }
                emit(
                    "DEMO_AND_UI_SMOKE_OK: v0=${d0.healthReport.healthScore}, v5=${d5.healthReport.healthScore}, " +
                        "v7=${d7.healthReport.healthScore}, v9=${d9.healthReport.healthScore}, snapshots=${d9.state.snapshots.size}, " +
                        "v5Tiles=$paintedTiles",
                )
                emit(
                    "SLICE2_UI_SMOKE_OK: pruned=${slice2Prune.skippedFiles}/${slice2Prune.totalFiles}, " +
                        "diffAdded=${slice2Diff.filesAdded}, schemaChanges=${slice2Diff.schemaDiffs.size}, sqlChars=$sqlChars",
                )
            } finally {
                demoTmp.toFile().deleteRecursively()
            }

            emit("REAL_IDE_SMOKE_PASS")
            outFile?.let {
                Files.createDirectories(it.parent)
                Files.writeString(it, lines.joinToString(System.lineSeparator()) + System.lineSeparator())
            }
            exitProcess(0)
        } catch (t: Throwable) {
            val errMsg = "REAL_IDE_SMOKE_FAIL: ${t::class.java.name}: ${t.message}"
            lines += errMsg
            lines += t.stackTraceToString()
            System.err.println(errMsg)
            t.printStackTrace()
            log.error(errMsg, t)
            outFile?.let {
                runCatching {
                    Files.createDirectories(it.parent)
                    Files.writeString(it, lines.joinToString(System.lineSeparator()) + System.lineSeparator())
                }
            }
            exitProcess(1)
        }
    }
}
