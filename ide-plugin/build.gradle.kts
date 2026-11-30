import org.jetbrains.intellij.platform.gradle.IntelliJPlatformType
import org.jetbrains.intellij.platform.gradle.TestFrameworkType
import java.io.ByteArrayInputStream
import java.util.concurrent.TimeUnit
import java.util.zip.ZipFile
import java.util.zip.ZipInputStream

plugins {
    id("org.jetbrains.intellij.platform")
}

repositories {
    mavenCentral()
    intellijPlatform {
        defaultRepositories()
    }
}

configurations.named("runtimeClasspath") {
    exclude(group = "org.jetbrains.kotlin", module = "kotlin-stdlib")
    exclude(group = "org.jetbrains.kotlin", module = "kotlin-stdlib-common")
    exclude(group = "org.jetbrains.kotlin", module = "kotlin-stdlib-jdk7")
    exclude(group = "org.jetbrains.kotlin", module = "kotlin-stdlib-jdk8")
    exclude(group = "org.jetbrains.kotlin", module = "kotlin-reflect")
    exclude(group = "org.jetbrains.kotlinx", module = "kotlinx-coroutines-core")
    exclude(group = "org.jetbrains.kotlinx", module = "kotlinx-coroutines-core-jvm")
    exclude(group = "org.jetbrains.kotlinx", module = "kotlinx-coroutines-jdk8")
    exclude(group = "org.slf4j", module = "slf4j-api")
    exclude(group = "org.apache.hadoop")
    exclude(group = "io.airlift", module = "aircompressor")
    exclude(group = "org.apache.httpcomponents.client5")
    exclude(group = "org.apache.httpcomponents.core5")
    exclude(group = "software.amazon.awssdk", module = "netty-nio-client")
    exclude(group = "software.amazon.awssdk", module = "apache-client")
    exclude(group = "software.amazon.awssdk", module = "apache5-client")
}

dependencies {
    implementation(project(":core-model"))
    implementation(project(":engine-storage"))
    implementation(project(":engine-iceberg"))
    implementation(project(":engine-delta"))
    implementation(project(":engine-diagnostics"))

    // JetBrains TestFramework JUnit5TestSessionListener references junit.framework.TestCase
    testImplementation("junit:junit:4.13.2")

    intellijPlatform {
        intellijIdeaCommunity("2024.3")
        pluginVerifier()
        zipSigner()
        testFramework(TestFrameworkType.Platform)
    }
}

val marketplaceProductCode: String? = providers.gradleProperty("lakehouseProductCode").orNull
val marketplaceReleaseDate: String = providers.gradleProperty("lakehouseReleaseDate").orElse("20261129").get()
val marketplaceReleaseVersion: String = providers.gradleProperty("lakehouseReleaseVersion").orElse("20261").get()
val pluginEdition: String = providers.gradleProperty("lakehouseEdition")
    .orElse(if (marketplaceProductCode.isNullOrBlank()) "free" else "freemium")
    .get()
    .trim()
    .lowercase()
require(pluginEdition == "free" || pluginEdition == "freemium") {
    "Invalid -PlakehouseEdition='$pluginEdition' (expected 'free' or 'freemium')."
}

val localVerifyIdeDirs: String = providers.gradleProperty("localVerifyIdeDirs").orElse("").get()
val verifyAudienceIdes: Boolean = providers.gradleProperty("verifyAudienceIdes").orElse("false").get().toBoolean()
// JetBrains Marketplace upload cap is 400 MB; 32.0 MB is our internal lean-packaging ceiling
// (~8.9 MB multi-OS zstd-jni + snappy-java codecs + ~20.5 MB AWS SDK/Iceberg/Hardwood + ~0.7 MB plugin).
val maxPluginZipMb: Double = providers.gradleProperty("lakehouseMaxZipMb").orElse("32.0").get().toDouble()

val generatedProductResourceDir = layout.buildDirectory.dir("generated-product-resources")
val generateProductProperties = tasks.register("generateProductProperties") {
    outputs.dir(generatedProductResourceDir)
    val codeValue = marketplaceProductCode.orEmpty().trim()
    inputs.property("lakehouseProductCode", codeValue)
    inputs.property("lakehouseEdition", pluginEdition)
    doLast {
        val outFile = generatedProductResourceDir.get().file("META-INF/lakehouse-product.properties").asFile
        outFile.parentFile.mkdirs()
        val propsText = buildString {
            appendLine("edition=$pluginEdition")
            if (codeValue.isNotEmpty()) {
                appendLine("code=$codeValue")
            }
        }
        outFile.writeText(propsText)
    }
}

sourceSets.named("main") {
    resources.srcDir(generatedProductResourceDir)
}

tasks.named("processResources") {
    dependsOn(generateProductProperties)
}

intellijPlatform {
    buildSearchableOptions = false

    pluginConfiguration {
        id = "com.lakehouselens.plugin"
        name = "Lakehouse Lens"
        version = project.version.toString()

        ideaVersion {
            sinceBuild = "243"
            untilBuild = provider { null }
        }

        if (!marketplaceProductCode.isNullOrBlank()) {
            productDescriptor {
                code = marketplaceProductCode
                releaseDate = marketplaceReleaseDate
                releaseVersion = marketplaceReleaseVersion
                optional = true
                eap = false
            }
        }
    }

    pluginVerification {
        ides {
            val dirs = localVerifyIdeDirs
                .split(';', ',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
            if (dirs.isNotEmpty()) {
                dirs.forEach { dirPath ->
                    val dirFile = file(dirPath)
                    if (dirFile.exists()) {
                        local(dirFile)
                    } else {
                        logger.warn("Skipping missing -PlocalVerifyIdeDirs entry: $dirPath")
                    }
                }
            } else if (verifyAudienceIdes) {
                create(IntelliJPlatformType.IntellijIdeaCommunity, "2024.3")
                create(IntelliJPlatformType.PyCharmProfessional, "2024.3")
                create(IntelliJPlatformType.DataGrip, "2024.3")
            } else {
                recommended()
            }
        }
    }
}

tasks.named<Test>("test") {
    dependsOn("buildPlugin")
}

// ---------------------------------------------------------------------------------------------
// Live-IDE smoke test.
//
// ./gradlew :ide-plugin:runSmoke                                  (IDE: the compile-target platform, 2024.3)
// ./gradlew :ide-plugin:runSmoke -PsmokeIdeDir="C:/Program Files/JetBrains/IntelliJ IDEA 2026.2.0.1"
//
// Installs the UNMODIFIED production ZIP plus the external smoke harness into an isolated
// sandbox, launches the real IDE headlessly with the `lakehouse-lens` app starter, and fails the
// build unless the harness reports REAL_IDE_SMOKE_PASS and idea.log has no Lakehouse Lens errors.
//
// Optional properties:
//   -PsmokeIdeDir=<IDE install dir>   -PsmokeTables=<path;path;...>   -PsmokeTimeoutSec=120
//   -PsmokeRequireFixtures=true       fail (instead of warn) when a default fixture table is missing (CI)
// ---------------------------------------------------------------------------------------------
val smokeHarnessJar = tasks.register<Jar>("smokeHarnessJar") {
    group = "verification"
    description = "Packages the external smoke-harness companion plugin (never shipped to Marketplace)."
    dependsOn("testClasses")
    archiveBaseName.set("smoke-harness")
    archiveVersion.set("")
    destinationDirectory.set(layout.buildDirectory.dir("smoke/harness"))
    from(sourceSets["test"].output.classesDirs) {
        include("com/lakehouselens/plugin/smoke/**")
    }
    from(layout.projectDirectory.dir("src/smoke/descriptor"))
}

tasks.register("runSmoke") {
    group = "verification"
    description = "Launches a real headless IDE with the production plugin ZIP and runs the live smoke harness."
    dependsOn("buildPlugin", smokeHarnessJar)

    val smokeIdeDirProp = providers.gradleProperty("smokeIdeDir")
    val smokeTablesProp = providers.gradleProperty("smokeTables")
    val smokeTimeoutSec = providers.gradleProperty("smokeTimeoutSec").orElse("120").map { it.toLong() }
    val smokeRequireFixtures = providers.gradleProperty("smokeRequireFixtures").map { it.toBoolean() }.orElse(false)
    val fixtureRoot = rootProject.layout.projectDirectory.dir("fixture-factory/generated")
    val smokeBuildDir = layout.buildDirectory.dir("smoke")
    val harnessJarFile = smokeHarnessJar.flatMap { it.archiveFile }
    val pluginZipFile = tasks.named<Zip>("buildPlugin").flatMap { it.archiveFile }

    doLast {
        val ideDir = smokeIdeDirProp.orNull?.let { file(it) } ?: intellijPlatform.platformPath.toFile()
        val osName = System.getProperty("os.name").lowercase()
        val launcher = when {
            osName.contains("win") -> ideDir.resolve("bin/idea64.exe")
            osName.contains("mac") -> listOf(
                ideDir.resolve("Contents/MacOS/idea"),
                ideDir.resolve("MacOS/idea"),
                ideDir.resolve("bin/idea.sh"),
            ).firstOrNull { it.exists() } ?: ideDir.resolve("Contents/MacOS/idea")
            else -> ideDir.resolve("bin/idea.sh")
        }
        if (!launcher.exists()) throw GradleException("IDE launcher not found: $launcher (set -PsmokeIdeDir)")

        val buildTxt = listOf(
            ideDir.resolve("build.txt"),
            ideDir.resolve("Contents/Resources/build.txt"),
        ).firstOrNull { it.exists() } ?: ideDir.resolve("build.txt")
        val tag = (if (buildTxt.exists()) buildTxt.readText().trim() else ideDir.name)
            .replace(Regex("[^A-Za-z0-9._-]"), "_")

        val sandbox = smokeBuildDir.get().asFile.resolve(tag)
        sandbox.deleteRecursively()
        val pluginsDir = sandbox.resolve("plg").also { it.mkdirs() }
        val cfgDir = sandbox.resolve("cfg").also { it.mkdirs() }
        val sysDir = sandbox.resolve("sys").also { it.mkdirs() }
        val logDir = sandbox.resolve("log").also { it.mkdirs() }

        // 1. Unpack the unmodified production ZIP (with a zip-slip guard).
        val pluginsRoot = pluginsDir.canonicalFile
        ZipFile(pluginZipFile.get().asFile).use { zip ->
            zip.entries().asSequence().forEach { entry ->
                val target = pluginsDir.resolve(entry.name).canonicalFile
                if (!target.path.startsWith(pluginsRoot.path)) {
                    throw GradleException("Unsafe zip entry: ${entry.name}")
                }
                if (entry.isDirectory) {
                    target.mkdirs()
                } else {
                    target.parentFile.mkdirs()
                    zip.getInputStream(entry).use { input -> target.outputStream().use { input.copyTo(it) } }
                }
            }
        }

        // 2. Install the companion smoke-harness plugin next to it.
        val harnessLib = pluginsDir.resolve("smoke-harness/lib").also { it.mkdirs() }
        harnessJarFile.get().asFile.copyTo(harnessLib.resolve("smoke-harness.jar"), overwrite = true)

        // 3. Fixture tables to inspect.
        val tables: List<File> = smokeTablesProp.orNull
            ?.split(';')?.map { it.trim() }?.filter { it.isNotEmpty() }?.map { file(it) }
            ?: listOf(
                "delta_real_snappy",
                "delta_real_colmap",
                "delta_real_zstd",
                "iceberg_real_warehouse/analytics/orders",
            ).map { fixtureRoot.asFile.resolve(it) }
        val presentTables = tables.filter { it.exists() }
        tables.filterNot { it.exists() }.forEach {
            logger.warn("Smoke fixture missing (run fixture-factory/generate_fixtures.py): $it")
        }
        if (smokeRequireFixtures.get() && presentTables.size != tables.size) {
            throw GradleException(
                "-PsmokeRequireFixtures=true but ${tables.size - presentTables.size} fixture table(s) are missing " +
                    "(run fixture-factory/generate_fixtures.py).",
            )
        }

        // 4. Isolated JVM options (the launcher reads IDEA_VM_OPTIONS).
        fun fwd(f: File) = f.absolutePath.replace('\\', '/')
        val vmOptions = sandbox.resolve("idea.vmoptions")
        vmOptions.writeText(
            listOf(
                "-Xms256m",
                "-Xmx1024m",
                "-Didea.config.path=${fwd(cfgDir)}",
                "-Didea.system.path=${fwd(sysDir)}",
                "-Didea.log.path=${fwd(logDir)}",
                "-Didea.plugins.path=${fwd(pluginsDir)}",
                "-Djava.awt.headless=true",
            ).joinToString("\n", postfix = "\n"),
        )

        val outFile = sandbox.resolve("smoke-out.txt")
        val stdout = sandbox.resolve("stdout.txt")
        val stderr = sandbox.resolve("stderr.txt")
        val command = listOf(launcher.absolutePath, "lakehouse-lens", "--out=${fwd(outFile)}") +
            presentTables.map { fwd(it) }
        logger.lifecycle("Smoke IDE: $tag ($ideDir)")
        logger.lifecycle("Smoke sandbox: $sandbox")

        val pb = ProcessBuilder(command)
            .directory(sandbox)
            .redirectOutput(stdout)
            .redirectError(stderr)
        pb.environment()["IDEA_VM_OPTIONS"] = vmOptions.absolutePath
        val proc = pb.start()
        val finished = proc.waitFor(smokeTimeoutSec.get(), TimeUnit.SECONDS)
        if (!finished) {
            proc.destroyForcibly()
            throw GradleException("Smoke run timed out after ${smokeTimeoutSec.get()}s; see $stdout and $stderr")
        }

        val outLines = if (outFile.exists()) outFile.readLines() else emptyList()
        println("=== LIVE IDE SMOKE ($tag) ===")
        outLines.filterNot { it.startsWith("CLASSLOADERS:") }.take(40).forEach { println(it) }

        val problems = mutableListOf<String>()
        if (proc.exitValue() != 0) problems += "IDE exited with code ${proc.exitValue()}"
        if (outLines.none { it == "REAL_IDE_SMOKE_PASS" }) {
            problems += "REAL_IDE_SMOKE_PASS marker missing from $outFile"
        }
        val ideaLog = logDir.resolve("idea.log")
        if (ideaLog.exists()) {
            val bad = ideaLog.readLines().filter { l ->
                (l.contains(" SEVERE ") || l.contains(" ERROR ")) && l.contains("lakehouselens", ignoreCase = true)
            }
            if (bad.isNotEmpty()) {
                problems += "idea.log has ${bad.size} Lakehouse Lens error line(s), first: ${bad.first()}"
            }
        } else {
            problems += "idea.log not found in $logDir"
        }
        if (problems.isNotEmpty()) {
            throw GradleException(
                "Live IDE smoke FAILED ($tag):\n  - " + problems.joinToString("\n  - ") + "\nSandbox: $sandbox",
            )
        }
        println("OK :ide-plugin:runSmoke passed on $tag (${presentTables.size} fixture table(s)).")
    }
}

tasks.register("verifyPluginDistClean") {
    group = "verification"
    description = "Verifies packaged Marketplace .zip size (<=$maxPluginZipMb MB), full lib/ listing, and zero colliding platform/Hadoop/unused jars."
    dependsOn("buildPlugin")

    doLast {
        val distDir = layout.buildDirectory.dir("distributions").get().asFile
        val zips = distDir.listFiles { f -> f.extension.equals("zip", ignoreCase = true) }?.toList().orEmpty()
        if (zips.isEmpty()) {
            throw GradleException("No distribution .zip found in $distDir")
        }
        val zipFile = zips.maxByOrNull { it.lastModified() }!!
        val forbiddenPrefixes = listOf(
            "hadoop",
            "kotlin-stdlib",
            "kotlin-reflect",
            "kotlinx-coroutines",
            "slf4j-api",
            "netty-nio-client",
            "apache-client",
            "apache5-client",
            "httpclient5",
            "httpcore5",
            "jackson-module-kotlin",
            "aircompressor",
        )
        val bundledJars = mutableListOf<Pair<String, Long>>()
        val violations = mutableListOf<String>()

        ZipFile(zipFile).use { zip ->
            zip.entries().asSequence()
                .filter { !it.isDirectory && it.name.endsWith(".jar", ignoreCase = true) }
                .forEach { entry ->
                    val jarName = entry.name.substringAfterLast('/')
                    bundledJars += jarName to entry.size
                    val lower = jarName.lowercase()
                    forbiddenPrefixes.firstOrNull { lower.startsWith(it) || (it == "hadoop" && lower.contains("hadoop")) }?.let { hit ->
                        violations += "Forbidden jar in distribution zip ($hit): ${entry.name}"
                    }
                }
        }

        val sizeMb = zipFile.length() / (1024.0 * 1024.0)
        println("=== PLUGIN DISTRIBUTION REPORT ===")
        println("ZIP: ${zipFile.absolutePath}")
        println("ZIP Size: ${String.format("%.2f", sizeMb)} MB (${zipFile.length()} bytes)")
        println("Bundled lib/ jars (${bundledJars.size}):")
        bundledJars.sortedBy { it.first }.forEach { (name, sz) ->
            println("  - $name (${String.format("%.1f", sz / 1024.0)} KB)")
        }

        val reportFile = layout.buildDirectory.file("reports/plugin-dist-listing.txt").get().asFile
        reportFile.parentFile.mkdirs()
        reportFile.writeText(
            buildString {
                appendLine("ZIP=${zipFile.absolutePath}")
                appendLine("SIZE_BYTES=${zipFile.length()}")
                appendLine("SIZE_MB=${String.format("%.2f", sizeMb)}")
                appendLine("JAR_COUNT=${bundledJars.size}")
                bundledJars.sortedBy { it.first }.forEach { (n, s) -> appendLine("$n\t$s") }
            }
        )

        if (sizeMb > maxPluginZipMb) {
            violations += "Distribution zip exceeds hard size budget: ${String.format("%.2f", sizeMb)} MB > ${String.format("%.2f", maxPluginZipMb)} MB (override via -PlakehouseMaxZipMb=...)"
        }
        if (violations.isNotEmpty()) {
            throw GradleException("Distribution zip cleanliness / size check failed:\n" + violations.joinToString("\n"))
        }
        println("OK :ide-plugin:verifyPluginDistClean passed (${String.format("%.2f", sizeMb)} MB <= ${String.format("%.2f", maxPluginZipMb)} MB, 0 forbidden jars).")
    }
}

tasks.register("checkPlatformPackageCollisions") {
    group = "verification"
    description = "Diffs package roots inside the built plugin zip against IntelliJ Platform compileClasspath SDK jars."
    dependsOn("buildPlugin")
    val compileCp = configurations.named("compileClasspath")
    val runtimeCp = configurations.named("runtimeClasspath")

    doLast {
        val distDir = layout.buildDirectory.dir("distributions").get().asFile
        val zipFile = distDir.listFiles { f -> f.extension.equals("zip", ignoreCase = true) }
            ?.maxByOrNull { it.lastModified() }
            ?: throw GradleException("No distribution .zip found in $distDir")

        fun packageRoot(classEntry: String): String? {
            if (!classEntry.endsWith(".class") || classEntry.startsWith("META-INF/")) return null
            val lastSlash = classEntry.lastIndexOf('/')
            if (lastSlash <= 0) return null
            val pkg = classEntry.substring(0, lastSlash).replace('/', '.')
            val parts = pkg.split('.')
            return if (parts.size >= 3) parts.take(3).joinToString(".") else pkg
        }

        val pluginPackages = HashMap<String, MutableSet<String>>()
        ZipFile(zipFile).use { zip ->
            zip.entries().asSequence()
                .filter { !it.isDirectory && it.name.endsWith(".jar", ignoreCase = true) }
                .forEach { entry ->
                    val jarName = entry.name.substringAfterLast('/')
                    // Skip our own modules
                    if (jarName.startsWith("core-model") ||
                        jarName.startsWith("engine-") ||
                        jarName.startsWith("ide-plugin")
                    ) return@forEach
                    zip.getInputStream(entry).use { raw ->
                        ZipInputStream(ByteArrayInputStream(raw.readBytes())).use { inner ->
                            var e = inner.nextEntry
                            while (e != null) {
                                packageRoot(e.name)?.let { root ->
                                    pluginPackages.getOrPut(root) { linkedSetOf() } += jarName
                                }
                                e = inner.nextEntry
                            }
                        }
                    }
                }
        }

        val runtimeNames = runtimeCp.get().files.map { it.name }.toSet()
        val platformJars = compileCp.get().files.filter { f ->
            f.exists() && f.extension.equals("jar", ignoreCase = true) && f.name !in runtimeNames
        }

        val platformPackages = HashMap<String, MutableSet<String>>()
        platformJars.forEach { jar ->
            ZipFile(jar).use { z ->
                z.entries().asSequence().forEach { e ->
                    packageRoot(e.name)?.let { root ->
                        platformPackages.getOrPut(root) { linkedSetOf() } += jar.name
                    }
                }
            }
        }

        val collisions = pluginPackages.keys.intersect(platformPackages.keys).sorted()
        val reportFile = layout.buildDirectory.file("reports/platform-package-collisions.txt").get().asFile
        reportFile.parentFile.mkdirs()
        reportFile.writeText(
            buildString {
                appendLine("Plugin external jars checked against ${platformJars.size} platform SDK jars.")
                appendLine("Overlapping 3-segment package roots (${collisions.size}):")
                collisions.forEach { pkg ->
                    appendLine("  $pkg | plugin=${pluginPackages[pkg]} | platform=${platformPackages[pkg]?.take(3)}")
                }
            }
        )
        println("Platform package collision audit (${collisions.size} overlapping roots across ${platformJars.size} SDK jars) -> ${reportFile.absolutePath}")
        collisions.forEach { pkg ->
            println("  COLLISION: $pkg -> plugin=${pluginPackages[pkg]} vs platform=${platformPackages[pkg]?.take(2)}")
        }
    }
}

tasks.register("printPluginRuntimeDeps") {
    group = "verification"
    description = "Lists exact resolved runtime jars for NOTICE / license tracking."
    val runtimeCp = configurations.named("runtimeClasspath")

    doLast {
        val reportFile = layout.buildDirectory.file("reports/plugin-runtime-jars.txt").get().asFile
        reportFile.parentFile.mkdirs()
        val files = runtimeCp.get().files.sortedBy { it.name }
        reportFile.writeText(files.joinToString("\n") { "${it.name}\t${it.length()}" })
        println("Wrote ${files.size} runtime jar entries to ${reportFile.absolutePath}")
    }
}
