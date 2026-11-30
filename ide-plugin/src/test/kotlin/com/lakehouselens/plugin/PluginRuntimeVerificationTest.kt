package com.lakehouselens.plugin

import com.fasterxml.jackson.databind.ObjectMapper
import com.intellij.openapi.actionSystem.ActionUpdateThread
import com.intellij.openapi.project.DumbAware
import com.intellij.ui.LicensingFacade
import com.lakehouselens.delta.DeltaAddFile
import com.lakehouselens.delta.DeltaInspector
import com.lakehouselens.delta.HardwoodDeltaCheckpointReader
import com.lakehouselens.iceberg.IcebergInspector
import com.lakehouselens.iceberg.withContextClassLoader
import com.lakehouselens.storage.CancellationSignal
import com.lakehouselens.storage.LocalFileStorage
import com.lakehouselens.storage.S3AuthMode
import com.lakehouselens.storage.S3CompatibleStorage
import com.lakehouselens.storage.S3StorageConfig
import com.sun.net.httpserver.HttpsConfigurator
import com.sun.net.httpserver.HttpsServer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.management.ManagementFactory
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Proxy
import java.net.ProxySelector
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketAddress
import java.net.URI
import java.net.URL
import java.net.URLClassLoader
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyStore
import java.security.MessageDigest
import java.security.PrivateKey
import java.security.Signature
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import java.util.Base64
import java.util.Date
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.ZipFile
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory
import kotlin.concurrent.thread

class PluginRuntimeVerificationTest {

    private val mapper = ObjectMapper()

    private fun repoRoot(): Path {
        val candidates = listOf(Path.of("."), Path.of(".."))
        return candidates.firstOrNull { Files.exists(it.resolve("fixture-factory/generated")) }
            ?: error("Could not locate repo root containing fixture-factory/generated.")
    }

    private fun fixtureRoot(): Path = repoRoot().resolve("fixture-factory/generated")

    @Test
    fun `runtime runs Hardwood on authentic Snappy and ZSTD Delta checkpoints without preview or native flags`() {
        val inputArgs = ManagementFactory.getRuntimeMXBean().inputArguments
        println(
            "RUNTIME_INFO: vmName=${System.getProperty("java.vm.name")}, " +
                "vmVersion=${System.getProperty("java.vm.version")}, " +
                "vendor=${System.getProperty("java.vm.vendor")}, " +
                "javaHome=${System.getProperty("java.home")}, " +
                "inputArgs=$inputArgs",
        )
        assertTrue(inputArgs.none { it.contains("--enable-preview") }, "Plugin runtime must not rely on --enable-preview: $inputArgs")
        assertTrue(inputArgs.none { it.contains("--enable-native-access") }, "Plugin runtime must not require --enable-native-access: $inputArgs")

        val root = fixtureRoot()
        val reader = HardwoodDeltaCheckpointReader()

        for (fixtureName in listOf("delta_real_snappy", "delta_real_zstd")) {
            val tblDir = root.resolve(fixtureName)
            val oracle = mapper.readTree(Files.readString(tblDir.resolve("oracle.json")))
            val ckptFile = Files.list(tblDir.resolve("_delta_log")).use { stream ->
                stream.filter { it.fileName.toString().endsWith(".checkpoint.parquet") }
                    .findFirst()
                    .orElseThrow()
            }

            val adds = ArrayList<DeltaAddFile>()
            reader.readCheckpointFile(
                localFile = ckptFile,
                includeStats = true,
                onProtocol = {},
                onMetaData = {},
                onAdd = { adds += it },
                onRemove = {},
                onDomainMetadata = {},
                onSidecar = {},
            )

            assertEquals(oracle.path("file_count").asInt(), adds.size, "Decoded Add entries mismatch in $fixtureName")

            val state = DeltaInspector().inspect(LocalFileStorage(tblDir), includeStats = true)
            assertEquals(oracle.path("file_count").asLong(), state.files.totalObservedDataFiles)
            assertEquals(oracle.path("total_bytes").asLong(), state.files.totalObservedDataBytes)
            assertEquals(oracle.path("total_records").asLong(), state.files.totalObservedRecords)
        }
    }

    @Test
    fun `runCancellableBlocking immediately trips CancellationSignal while blocking on IO dispatcher`() = runBlocking {
        val enteredBlock = CountDownLatch(1)
        val sawSignalCancelled = AtomicBoolean(false)
        var cancellationThrown: Throwable? = null

        val job = launch(Dispatchers.Default) {
            try {
                LakehouseProjectService.runCancellableBlocking(Dispatchers.IO) { signal: CancellationSignal ->
                    enteredBlock.countDown()
                    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
                    while (!signal.isCancelled() && System.nanoTime() < deadline) {
                        Thread.sleep(10)
                    }
                    sawSignalCancelled.set(signal.isCancelled())
                    signal.throwIfCancelled()
                }
            } catch (t: Throwable) {
                cancellationThrown = t
                if (t is CancellationException) throw t
            }
        }

        assertTrue(enteredBlock.await(2, TimeUnit.SECONDS))
        Thread.sleep(40)
        val t0 = System.nanoTime()
        job.cancelAndJoin()
        val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0)

        assertTrue(sawSignalCancelled.get(), "CancellationSignal must be set while blocking IO loop is active")
        assertTrue(cancellationThrown is CancellationException, "Structured CancellationException must not be swallowed (got $cancellationThrown)")
        assertTrue(elapsedMs < 1500, "Cancellation took too long: ${elapsedMs}ms")
        println("COROUTINE_CANCEL_PROOF: sawSignalCancelled=${sawSignalCancelled.get()}, elapsedMs=$elapsedMs")
    }

    @Test
    fun `packaged distribution zip runs Iceberg and Delta inspectors in isolated URLClassLoader without kotlin-reflect or jackson-module-kotlin`(
        @TempDir unpackDir: Path,
    ) {
        val distDir = repoRoot().resolve("ide-plugin/build/distributions")
        val zipPath = Files.list(distDir).use { s ->
            s.filter { it.fileName.toString().endsWith(".zip") }
                .findFirst()
                .orElseThrow { IllegalStateException("Expected packaged plugin ZIP under $distDir") }
        }

        val jarUrls = ArrayList<URL>()
        ZipFile(zipPath.toFile()).use { zip ->
            zip.entries().asSequence()
                .filter { !it.isDirectory && it.name.endsWith(".jar") }
                .forEach { entry ->
                    val name = entry.name.substringAfterLast('/')
                    val target = unpackDir.resolve(name)
                    zip.getInputStream(entry).use { input ->
                        Files.copy(input, target)
                    }
                    jarUrls += target.toUri().toURL()
                }
        }
        assertTrue(jarUrls.isNotEmpty(), "Expected lib jars inside $zipPath")

        val mainPluginJar = Files.list(unpackDir).use { s ->
            s.filter { p ->
                val fn = p.fileName.toString()
                fn.startsWith("ide-plugin-") && fn.endsWith(".jar")
            }.findFirst().orElseThrow { IllegalStateException("Expected ide-plugin-*.jar inside $zipPath") }
        }
        ZipFile(mainPluginJar.toFile()).use { jar ->
            assertNotNull(jar.getEntry("META-INF/pluginIcon.svg"), "Missing Marketplace light pluginIcon.svg")
            assertNotNull(jar.getEntry("META-INF/pluginIcon_dark.svg"), "Missing Marketplace dark pluginIcon_dark.svg")
            val propsEntry = jar.getEntry("META-INF/lakehouse-product.properties")
            assertNotNull(propsEntry, "Missing META-INF/lakehouse-product.properties")
            val propsText = jar.getInputStream(propsEntry).bufferedReader(StandardCharsets.UTF_8).readText()
            assertTrue(propsText.lines().any { it.trim() == "edition=free" }, "Expected edition=free in properties:\n$propsText")
        }

        // Construct a strict parent classloader exposing ONLY JDK + core Kotlin stdlib + SLF4J API
        // (matching IntelliJ PluginClassLoader delegation boundaries; hiding kotlin-reflect, jackson-module-kotlin, junit, etc.)
        val testParent = PluginRuntimeVerificationTest::class.java.classLoader
        val strictParent = object : ClassLoader(getPlatformClassLoader()) {
            override fun loadClass(name: String, resolve: Boolean): Class<*> {
                val allowed = (
                    name.startsWith("kotlin.") &&
                        !name.startsWith("kotlin.reflect.full.") &&
                        !name.startsWith("kotlin.reflect.jvm.")
                    ) ||
                    name.startsWith("org.slf4j.") ||
                    name.startsWith("org.jetbrains.annotations.")
                if (allowed) {
                    return try {
                        testParent.loadClass(name)
                    } catch (_: ClassNotFoundException) {
                        super.loadClass(name, resolve)
                    }
                }
                return super.loadClass(name, resolve)
            }
        }

        val root = fixtureRoot()
        val icebergOracle = Files.walk(root.resolve("iceberg_real_warehouse")).use { stream ->
            stream.filter { it.fileName.toString() == "oracle.json" }.findFirst().orElseThrow().parent
        }
        val deltaSnappyDir = root.resolve("delta_real_snappy")
        val deltaZstdDir = root.resolve("delta_real_zstd")

        URLClassLoader(jarUrls.toTypedArray(), strictParent).use { pkgLoader ->
            // Verify omitted/forbidden libraries are genuinely absent from the ZIP classloader
            assertThrows(ClassNotFoundException::class.java) {
                pkgLoader.loadClass("kotlin.reflect.full.KClasses")
            }
            assertThrows(ClassNotFoundException::class.java) {
                pkgLoader.loadClass("com.fasterxml.jackson.module.kotlin.KotlinModule")
            }
            assertThrows(ClassNotFoundException::class.java) {
                pkgLoader.loadClass("io.airlift.aircompressor.zstd.ZstdDecompressor")
            }
            assertThrows(ClassNotFoundException::class.java) {
                pkgLoader.loadClass("org.apache.hadoop.fs.FileSystem")
            }

            withContextClassLoader(pkgLoader) {
                val storageCls = pkgLoader.loadClass("com.lakehouselens.storage.LocalFileStorage")
                val tableStorageIf = pkgLoader.loadClass("com.lakehouselens.storage.TableStorage")
                val cancelIf = pkgLoader.loadClass("com.lakehouselens.storage.CancellationSignal")
                val cancelNone = pkgLoader.loadClass("com.lakehouselens.storage.CancellationSignal\$None")
                    .getField("INSTANCE").get(null)

                val diskCacheCls = pkgLoader.loadClass("com.lakehouselens.storage.DiskMetadataCache")
                val storageRebaserCls = pkgLoader.loadClass("com.lakehouselens.storage.PathRebaser")
                val storageCtor = storageCls.getConstructor(Path::class.java, diskCacheCls, storageRebaserCls)
                val rebaserCtor = storageRebaserCls.getConstructor(String::class.java, List::class.java)

                fun newLocalStorage(path: Path): Any {
                    val rebaser = rebaserCtor.newInstance(path.toUri().toString(), emptyList<String>())
                    return storageCtor.newInstance(path, null, rebaser)
                }

                // 1. Inspect real pyiceberg fixture strictly from packaged ZIP jars
                val icebergInspectorObj = pkgLoader.loadClass("com.lakehouselens.iceberg.IcebergInspector")
                    .getField("INSTANCE").get(null)
                val icebergInspectMethod = pkgLoader.loadClass("com.lakehouselens.iceberg.IcebergInspector")
                    .getMethod(
                        "inspect",
                        tableStorageIf,
                        String::class.java,
                        java.lang.Long::class.java,
                        Int::class.javaPrimitiveType,
                        cancelIf,
                    )
                val iceState = icebergInspectMethod.invoke(
                    icebergInspectorObj,
                    newLocalStorage(icebergOracle),
                    null,
                    null,
                    250_000,
                    cancelNone,
                )
                val iceFilesStore = iceState.javaClass.getMethod("getFiles").invoke(iceState)
                val iceCount = iceFilesStore.javaClass.getMethod("getTotalObservedDataFiles").invoke(iceFilesStore) as Long
                assertEquals(4L, iceCount)

                // 2. Inspect real deltalake Snappy & PyArrow ZSTD fixtures strictly from packaged ZIP jars
                val deltaInspectorCls = pkgLoader.loadClass("com.lakehouselens.delta.DeltaInspector")
                val deltaInspector = deltaInspectorCls.getDeclaredConstructor().newInstance()
                val deltaInspectMethod = deltaInspectorCls.getMethod(
                    "inspect",
                    tableStorageIf,
                    java.lang.Long::class.java,
                    Boolean::class.javaPrimitiveType,
                    Int::class.javaPrimitiveType,
                    cancelIf,
                )

                val snappyState = deltaInspectMethod.invoke(deltaInspector, newLocalStorage(deltaSnappyDir), null, true, 250_000, cancelNone)
                val snappyCount = snappyState.javaClass.getMethod("getFiles").invoke(snappyState)
                    .let { it.javaClass.getMethod("getTotalObservedDataFiles").invoke(it) as Long }
                assertEquals(4L, snappyCount)

                val zstdState = deltaInspectMethod.invoke(deltaInspector, newLocalStorage(deltaZstdDir), null, true, 250_000, cancelNone)
                val zstdCount = zstdState.javaClass.getMethod("getFiles").invoke(zstdState)
                    .let { it.javaClass.getMethod("getTotalObservedDataFiles").invoke(it) as Long }
                assertEquals(4L, zstdCount)

                println("ZIP_ISOLATION_PROOF: zip=${zipPath.fileName}, jars=${jarUrls.size}, icebergFiles=$iceCount, deltaSnappyFiles=$snappyCount, deltaZstdFiles=$zstdCount")
            }
        }
    }

    @Test
    fun `context classloader isolation succeeds when thread CCL is PlatformClassLoader`() {
        val root = fixtureRoot()
        val deltaDir = root.resolve("delta_real_snappy")
        val icebergOracleFile = Files.walk(root.resolve("iceberg_real_warehouse")).use { stream ->
            stream.filter { it.fileName.toString() == "oracle.json" }.findFirst().orElseThrow()
        }
        val icebergDir = icebergOracleFile.parent

        val thread = Thread.currentThread()
        val originalCcl = thread.contextClassLoader
        try {
            thread.contextClassLoader = ClassLoader.getPlatformClassLoader()

            val icebergState = withContextClassLoader(PluginRuntimeVerificationTest::class.java.classLoader) {
                IcebergInspector.inspect(LocalFileStorage(icebergDir))
            }
            val deltaState = withContextClassLoader(PluginRuntimeVerificationTest::class.java.classLoader) {
                DeltaInspector().inspect(LocalFileStorage(deltaDir))
            }

            assertEquals(4L, icebergState.files.totalObservedDataFiles)
            assertEquals(4L, deltaState.files.totalObservedDataFiles)
            println("TCCL_ISOLATION_PROOF: icebergFiles=${icebergState.files.totalObservedDataFiles}, deltaFiles=${deltaState.files.totalObservedDataFiles}")
        } finally {
            thread.contextClassLoader = originalCcl
        }
    }

    @Test
    fun `aws sdk url-connection-client passes through ProxySelector CONNECT proxy and trusts custom self-signed CA for S3 AND STS AssumeRole profiles`(
        @TempDir tempDir: Path,
    ) {
        val keytool = findKeytool()
        val keystorePath = tempDir.resolve("corp-s3-ca.p12")
        val password = "changeit".toCharArray()
        runKeytool(
            keytool,
            "-genkeypair",
            "-alias", "corp-s3",
            "-keyalg", "RSA",
            "-keysize", "2048",
            "-validity", "2",
            "-storetype", "PKCS12",
            "-keystore", keystorePath.toString(),
            "-storepass", String(password),
            "-keypass", String(password),
            "-dname", "CN=127.0.0.1, O=LakehouseLensTest",
            "-ext", "san=ip:127.0.0.1,dns:localhost",
        )

        val ks = KeyStore.getInstance("PKCS12").apply {
            Files.newInputStream(keystorePath).use { load(it, password) }
        }
        val kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm()).apply { init(ks, password) }
        val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).apply { init(ks) }
        val serverSsl = SSLContext.getInstance("TLS").apply { init(kmf.keyManagers, tmf.trustManagers, null) }

        val commitJson = """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""" + "\n"
        val commitBytes = commitJson.toByteArray(StandardCharsets.UTF_8)
        val stsCalls = AtomicInteger(0)

        val httpsServer = HttpsServer.create(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0)
        httpsServer.httpsConfigurator = HttpsConfigurator(serverSsl)
        httpsServer.executor = Executors.newCachedThreadPool()
        httpsServer.createContext("/") { ex ->
            val path = ex.requestURI.path
            val query = ex.requestURI.rawQuery.orEmpty()
            val reqBody = ex.requestBody.readAllBytes().toString(StandardCharsets.UTF_8)

            when {
                reqBody.contains("Action=AssumeRole") -> {
                    stsCalls.incrementAndGet()
                    val stsXml = """
                        <AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
                          <AssumeRoleResult>
                            <Credentials>
                              <AccessKeyId>ASIA_TEST_SESSION_AK</AccessKeyId>
                              <SecretAccessKey>test-session-secret-key</SecretAccessKey>
                              <SessionToken>test-session-token-xyz</SessionToken>
                              <Expiration>2099-01-01T00:00:00Z</Expiration>
                            </Credentials>
                            <AssumedRoleUser>
                              <AssumedRoleId>AROAZZZ:lakehouse-lens</AssumedRoleId>
                              <Arn>arn:aws:sts::123456789012:assumed-role/LakehouseReader/lakehouse-lens</Arn>
                            </AssumedRoleUser>
                          </AssumeRoleResult>
                          <ResponseMetadata><RequestId>req-sts-1</RequestId></ResponseMetadata>
                        </AssumeRoleResponse>
                    """.trimIndent().toByteArray(StandardCharsets.UTF_8)
                    ex.responseHeaders.add("Content-Type", "text/xml")
                    ex.sendResponseHeaders(200, stsXml.size.toLong())
                    ex.responseBody.use { it.write(stsXml) }
                }

                path == "/corp-lakehouse" && query.contains("list-type=2") -> {
                    val xml = """
                        <?xml version="1.0" encoding="UTF-8"?>
                        <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                          <Name>corp-lakehouse</Name>
                          <Prefix>orders/_delta_log/</Prefix>
                          <KeyCount>1</KeyCount>
                          <MaxKeys>1000</MaxKeys>
                          <IsTruncated>false</IsTruncated>
                          <Contents>
                            <Key>orders/_delta_log/00000000000000000000.json</Key>
                            <LastModified>2026-11-29T00:00:00.000Z</LastModified>
                            <ETag>"test-etag"</ETag>
                            <Size>${commitBytes.size}</Size>
                            <StorageClass>STANDARD</StorageClass>
                          </Contents>
                        </ListBucketResult>
                    """.trimIndent().toByteArray(StandardCharsets.UTF_8)
                    ex.responseHeaders.add("Content-Type", "application/xml")
                    ex.sendResponseHeaders(200, xml.size.toLong())
                    ex.responseBody.use { it.write(xml) }
                }

                path.endsWith("/00000000000000000000.json") -> {
                    ex.responseHeaders.add("Content-Type", "application/json")
                    ex.sendResponseHeaders(200, commitBytes.size.toLong())
                    ex.responseBody.use { it.write(commitBytes) }
                }

                else -> ex.sendResponseHeaders(404, -1)
            }
        }
        httpsServer.start()
        val httpsPort = httpsServer.address.port

        val connectCount = AtomicInteger(0)
        val proxyRunning = AtomicBoolean(true)
        val proxySocket = ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"))
        val proxyPort = proxySocket.localPort
        val proxyAcceptThread = thread(isDaemon = true, name = "test-connect-proxy") {
            while (proxyRunning.get()) {
                val client = try {
                    proxySocket.accept()
                } catch (_: Exception) {
                    break
                }
                thread(isDaemon = true) { handleConnectClient(client, connectCount) }
            }
        }

        val previousSelector = ProxySelector.getDefault()
        ProxySelector.setDefault(object : ProxySelector() {
            override fun select(uri: URI): List<Proxy> =
                if (uri.host == "127.0.0.1" && uri.port == httpsPort) {
                    listOf(Proxy(Proxy.Type.HTTP, InetSocketAddress("127.0.0.1", proxyPort)))
                } else {
                    listOf(Proxy.NO_PROXY)
                }

            override fun connectFailed(uri: URI, sa: SocketAddress, ioe: java.io.IOException) = Unit
        })

        try {
            val s3Cfg = S3StorageConfig.forMinIO(
                endpoint = "https://127.0.0.1:$httpsPort",
                bucket = "corp-lakehouse",
                prefix = "orders",
                accessKeyId = "test-ak",
                secretAccessKey = "test-sk",
            )

            // Negative control: default JVM cacerts rejects self-signed CA
            S3CompatibleStorage(config = s3Cfg).use { untrustedClient ->
                assertThrows(Exception::class.java) {
                    untrustedClient.list("_delta_log")
                }
            }

            // Positive control 1: static keys with custom CA through CONNECT proxy
            S3CompatibleStorage(
                config = s3Cfg,
                trustManagersProvider = { tmf.trustManagers },
            ).use { trustedClient ->
                val entries = trustedClient.list("_delta_log")
                assertEquals(1, entries.size)
                val downloaded = trustedClient.readBytes("_delta_log/00000000000000000000.json")
                assertTrue(downloaded.toString(StandardCharsets.UTF_8).contains("\"minReaderVersion\":1"))
            }

            // Positive control 2: STS AssumeRole profile shares the EXACT same custom-CA + CONNECT-proxy HttpClient
            val awsConfigFile = tempDir.resolve("aws-config")
            Files.writeString(
                awsConfigFile,
                """
                [profile corp-base]
                aws_access_key_id = base-ak
                aws_secret_access_key = base-sk

                [profile corp-assume-role]
                role_arn = arn:aws:iam::123456789012:role/LakehouseReader
                source_profile = corp-base
                region = us-east-1
                """.trimIndent(),
            )
            val profileCfg = s3Cfg.copy(
                authMode = S3AuthMode.PROFILE,
                profileName = "corp-assume-role",
                accessKeyId = null,
                secretAccessKey = null,
                profileFileOverride = awsConfigFile,
                stsEndpointOverride = "https://127.0.0.1:$httpsPort",
            )
            // Negative control on STS: without custom CA, STS AssumeRole itself fails TLS
            S3CompatibleStorage(config = profileCfg).use { untrustedSts ->
                assertThrows(Exception::class.java) {
                    untrustedSts.list("_delta_log")
                }
            }

            S3CompatibleStorage(
                config = profileCfg,
                trustManagersProvider = { tmf.trustManagers },
            ).use { stsBackedStorage ->
                val entries = stsBackedStorage.list("_delta_log")
                assertEquals(1, entries.size)
                val jsonBytes = stsBackedStorage.readBytes("_delta_log/00000000000000000000.json")
                assertTrue(jsonBytes.toString(StandardCharsets.UTF_8).contains("\"minReaderVersion\":1"))
            }

            assertTrue(stsCalls.get() >= 1, "Expected STS AssumeRole call, got ${stsCalls.get()}")
            assertTrue(connectCount.get() >= 2, "Expected CONNECT calls for STS + S3, got ${connectCount.get()}")
            println("PROXY_STS_CA_PROOF: connectCount=${connectCount.get()}, stsCalls=${stsCalls.get()}")
        } finally {
            ProxySelector.setDefault(previousSelector)
            proxyRunning.set(false)
            runCatching { proxySocket.close() }
            proxyAcceptThread.join(1000)
            httpsServer.stop(0)
        }
    }

    @Test
    fun `action uses BGT and cryptographic LicenseGate verifies PKIX RSA keys, stamps, tamper resistance, and service gating`(
        @TempDir tempDir: Path,
    ) {
        val action = InspectLakehouseAction()
        assertEquals(ActionUpdateThread.BGT, action.actionUpdateThread)
        assertTrue(DumbAware::class.java.isInstance(action))

        // Generate real 2-tier PKIX Root CA -> Leaf Signing Cert using keytool
        val keytool = findKeytool()
        val password = "changeit"
        val caKsPath = tempDir.resolve("ca.p12")
        val leafKsPath = tempDir.resolve("leaf.p12")
        val caCerPath = tempDir.resolve("ca.pem")
        val leafCsrPath = tempDir.resolve("leaf.csr")
        val leafSignedPem = tempDir.resolve("leaf-signed.pem")

        runKeytool(
            keytool, "-genkeypair", "-alias", "jb-root", "-keyalg", "RSA", "-keysize", "2048", "-validity", "10",
            "-storetype", "PKCS12", "-keystore", caKsPath.toString(), "-storepass", password, "-keypass", password,
            "-dname", "CN=TestJetProfileCA", "-ext", "bc:c=ca:true",
        )
        runKeytool(
            keytool, "-exportcert", "-alias", "jb-root", "-rfc", "-keystore", caKsPath.toString(),
            "-storepass", password, "-file", caCerPath.toString(),
        )
        runKeytool(
            keytool, "-genkeypair", "-alias", "jb-leaf", "-keyalg", "RSA", "-keysize", "2048", "-validity", "5",
            "-storetype", "PKCS12", "-keystore", leafKsPath.toString(), "-storepass", password, "-keypass", password,
            "-dname", "CN=TestLicenseSigner",
        )
        runKeytool(
            keytool, "-certreq", "-alias", "jb-leaf", "-keystore", leafKsPath.toString(),
            "-storepass", password, "-file", leafCsrPath.toString(),
        )
        runKeytool(
            keytool, "-gencert", "-alias", "jb-root", "-keystore", caKsPath.toString(), "-storepass", password,
            "-infile", leafCsrPath.toString(), "-outfile", leafSignedPem.toString(), "-rfc",
        )
        runKeytool(
            keytool, "-importcert", "-noprompt", "-alias", "jb-root", "-keystore", leafKsPath.toString(),
            "-storepass", password, "-file", caCerPath.toString(),
        )
        runKeytool(
            keytool, "-importcert", "-noprompt", "-alias", "jb-leaf", "-keystore", leafKsPath.toString(),
            "-storepass", password, "-file", leafSignedPem.toString(),
        )

        val rootPem = Files.readString(caCerPath)
        val leafKs = KeyStore.getInstance("PKCS12").apply {
            Files.newInputStream(leafKsPath).use { load(it, password.toCharArray()) }
        }
        val leafKey = leafKs.getKey("jb-leaf", password.toCharArray()) as PrivateKey
        val leafCertDer = leafKs.getCertificate("jb-leaf").encoded
        val b64 = Base64.getEncoder()

        // 1. Default Free Edition build unlocks all capabilities cleanly while explicit
        // FREEMIUM edition rejects unassigned product code, null facade, and fake stamps.
        assertEquals(PluginEdition.FREE, LicenseGate.configuredEdition())
        assertEquals(null, LicenseGate.configuredProductCode())
        val defaultFreeEdition = LicenseGate.currentStatus(facade = null)
        assertTrue(defaultFreeEdition.isFreeEdition)
        assertTrue(defaultFreeEdition.isProActive)
        for (feat in LicenseFeature.entries) {
            assertTrue(LicenseGate.isFeatureAllowed(feat, defaultFreeEdition), "Free Edition must allow $feat")
        }
        val freeEditionStore = ConnectionConfigStore()
        freeEditionStore.upsertProfileGuarded(ConnectionProfile(id = "fe-1", displayName = "S3 One", kind = ConnectionKind.S3, bucket = "b1"), defaultFreeEdition)
        freeEditionStore.upsertProfileGuarded(ConnectionProfile(id = "fe-2", displayName = "R2 Two", kind = ConnectionKind.R2, bucket = "b2"), defaultFreeEdition)
        assertEquals(2, freeEditionStore.remoteProfiles().size)

        assertFalse(LicenseGate.currentStatus(facade = null, edition = PluginEdition.FREEMIUM).isProActive)
        val testProductCode = "TESTCODE"
        val fakeFacade = LicensingFacade().apply {
            confirmationStamps = mutableMapOf(testProductCode to "stamp-verified-001")
        }
        assertFalse(LicenseGate.currentStatus(productCode = testProductCode, facade = fakeFacade).isProActive)

        // 2. Cryptographically signed `key:` offline / JetBrains Account license
        val licenseId = "LLPRO12345"
        val licensePayload = """{"licenseId":"$licenseId","productCode":"$testProductCode"}"""
            .toByteArray(StandardCharsets.UTF_8)
        val keySig = Signature.getInstance("SHA1withRSA").apply {
            initSign(leafKey)
            update(licensePayload)
        }.sign()
        val signedKeyToken = "key:$licenseId-${b64.encodeToString(licensePayload)}-${b64.encodeToString(keySig)}-${b64.encodeToString(leafCertDer)}"

        val nowMs = System.currentTimeMillis()
        val keyFacade = LicensingFacade().apply {
            licensedTo = "Data Engineer"
            confirmationStamps = mutableMapOf(testProductCode to signedKeyToken)
            expirationDates = mutableMapOf(testProductCode to Date(nowMs + 86_400_000L * 30L))
        }
        // In FREEMIUM mode without a configured product code, even a signed token stays gated
        assertFalse(LicenseGate.currentStatus(facade = keyFacade, edition = PluginEdition.FREEMIUM).isProActive)

        val validKeyStatus = LicenseGate.currentStatus(
            productCode = testProductCode,
            facade = keyFacade,
            rootCertificatesPem = listOf(rootPem),
            nowMillis = nowMs,
        )
        assertTrue(validKeyStatus.isProActive, validKeyStatus.detail)
        assertNotNull(validKeyStatus.licensedTo)

        // Tampered payload or mismatched root CA must fail
        val tamperedPayload = """{"licenseId":"OTHERID"}""".toByteArray(StandardCharsets.UTF_8)
        val tamperedToken = "key:$licenseId-${b64.encodeToString(tamperedPayload)}-${b64.encodeToString(keySig)}-${b64.encodeToString(leafCertDer)}"
        keyFacade.confirmationStamps[testProductCode] = tamperedToken
        assertFalse(LicenseGate.currentStatus(productCode = testProductCode, facade = keyFacade, rootCertificatesPem = listOf(rootPem), nowMillis = nowMs).isProActive)

        // Real JetBrains roots reject test-CA signed key
        keyFacade.confirmationStamps[testProductCode] = signedKeyToken
        assertFalse(LicenseGate.currentStatus(productCode = testProductCode, facade = keyFacade, rootCertificatesPem = LicenseGate.DEFAULT_ROOT_CERTIFICATES, nowMillis = nowMs).isProActive)

        // 3. Cryptographically signed `stamp:` Floating License Server ticket
        val machineId = "machine-abc"
        val flsSig = Signature.getInstance("SHA256withRSA").apply {
            initSign(leafKey)
            update("$nowMs:$machineId".toByteArray(StandardCharsets.UTF_8))
        }.sign()
        val validStamp = "stamp:$machineId:$nowMs:$machineId:SHA256withRSA:${b64.encodeToString(flsSig)}:${b64.encodeToString(leafCertDer)}"
        val stampFacade = LicensingFacade().apply {
            licensedTo = "Enterprise Team"
            confirmationStamps = mutableMapOf(testProductCode to validStamp)
        }
        assertTrue(LicenseGate.currentStatus(productCode = testProductCode, facade = stampFacade, rootCertificatesPem = listOf(rootPem), nowMillis = nowMs).isProActive)
        // Freshness check rejects > 1h stale server stamps
        assertFalse(LicenseGate.currentStatus(productCode = testProductCode, facade = stampFacade, rootCertificatesPem = listOf(rootPem), nowMillis = nowMs + 7_200_000L).isProActive)

        // 4. Legacy/offline `eval:` trial confirmation stamps
        val futureEval = "eval:${nowMs + 86_400_000L * 14L}"
        val evalFacade = LicensingFacade().apply {
            licensedTo = "Trial User"
            confirmationStamps = mutableMapOf(testProductCode to futureEval)
        }
        val evalStatus = LicenseGate.currentStatus(productCode = testProductCode, facade = evalFacade, nowMillis = nowMs)
        assertTrue(evalStatus.isProActive, evalStatus.detail)
        assertTrue(evalStatus.isEvaluation)

        evalFacade.confirmationStamps[testProductCode] = "eval:${nowMs - 60_000L}"
        assertFalse(LicenseGate.currentStatus(productCode = testProductCode, facade = evalFacade, nowMillis = nowMs).isProActive)
        evalFacade.confirmationStamps[testProductCode] = "eval:not-a-timestamp"
        assertFalse(LicenseGate.currentStatus(productCode = testProductCode, facade = evalFacade, nowMillis = nowMs).isProActive)

        // 5. Embedded JetBrains Root Certificates: verify self-signature and pinned SHA-256 fingerprints
        val cf = CertificateFactory.getInstance("X.509")
        val parsedRoots = LicenseGate.DEFAULT_ROOT_CERTIFICATES.map { pem ->
            (cf.generateCertificate(pem.byteInputStream()) as X509Certificate).also { cert ->
                cert.verify(cert.publicKey)
            }
        }
        assertEquals(2, parsedRoots.size)
        assertEquals("CN=JetProfile CA", parsedRoots[0].subjectX500Principal.name)
        assertEquals("CN=License Servers CA", parsedRoots[1].subjectX500Principal.name)

        fun sha256ColonHex(bytes: ByteArray): String =
            MessageDigest.getInstance("SHA-256").digest(bytes).joinToString(":") { "%02X".format(it) }

        assertEquals(
            "C3:AD:56:B0:21:5C:C0:12:76:5E:37:50:75:E7:EC:E4:91:CC:1C:57:18:6B:E4:CC:B6:66:86:F6:1B:C6:72:BD",
            sha256ColonHex(parsedRoots[0].encoded),
        )
        assertEquals(
            "CC:EE:AE:10:27:A1:99:BE:99:9F:FD:E7:7B:F6:9A:3C:DF:C6:24:8F:A2:66:7A:2F:70:34:9E:28:98:DA:28:BA",
            sha256ColonHex(parsedRoots[1].encoded),
        )

        // 6. Approved Freemium Free vs Pro split + 1-saved-remote-of-any-auth Free connection rule
        assertTrue(LicenseGate::class.java.declaredFields.none { it.name == "FREE_SNAPSHOT_HISTORY_LIMIT" })
        val freeStatus = LicenseGate.currentStatus(facade = null, edition = PluginEdition.FREEMIUM)
        for (freeFeat in listOf(
            LicenseFeature.LOCAL_INSPECTION,
            LicenseFeature.SINGLE_REMOTE_CONNECTION,
            LicenseFeature.TIME_SCRUB_HEATMAP,
            LicenseFeature.HEALTH_SCORE_AND_TOP_FINDING,
            LicenseFeature.BASIC_DAG_AND_SCHEMA,
            LicenseFeature.DEMO_LAKEHOUSE_GENERATOR,
            LicenseFeature.GENERIC_SQL_TEMPLATES,
        )) {
            assertTrue(LicenseGate.isFeatureAllowed(freeFeat, freeStatus), "Expected Free tier to allow $freeFeat")
        }
        for (proFeat in listOf(
            LicenseFeature.UNLIMITED_REMOTE_CONNECTIONS,
            LicenseFeature.DATA_SKIPPING_SIMULATOR,
            LicenseFeature.SNAPSHOT_DIFF,
            LicenseFeature.FINOPS_DOLLAR_ESTIMATES,
            LicenseFeature.PARAMETERIZED_MAINTENANCE_SQL,
        )) {
            assertFalse(LicenseGate.isFeatureAllowed(proFeat, freeStatus), "Expected Pro gate on $proFeat")
            assertThrows(ProLicenseRequiredException::class.java) {
                LicenseGate.requireFeature(proFeat, freeStatus)
            }
            LicenseGate.requireFeature(proFeat, validKeyStatus)
        }

        val store = ConnectionConfigStore()
        // Free allows unlimited local + 1 saved remote profile with ANY auth (SSO / Profile / AssumeRole)
        store.upsertProfileGuarded(ConnectionProfile(id = "loc-1", displayName = "Local", kind = ConnectionKind.LOCAL), freeStatus)
        store.upsertProfileGuarded(
            ConnectionProfile(
                id = "rem-1",
                displayName = "Corp SSO S3",
                kind = ConnectionKind.S3,
                bucket = "corp-lake",
                authMode = "PROFILE",
                awsProfileName = "prod-sso",
            ),
            freeStatus,
        )
        // Updating the same remote profile on Free succeeds
        store.upsertProfileGuarded(
            ConnectionProfile(id = "rem-1", displayName = "Corp SSO S3 Updated", kind = ConnectionKind.S3, bucket = "corp-lake", authMode = "PROFILE"),
            freeStatus,
        )
        // Adding a 2nd distinct remote profile on Free throws ProLicenseRequiredException
        assertThrows(ProLicenseRequiredException::class.java) {
            store.upsertProfileGuarded(
                ConnectionProfile(id = "rem-2", displayName = "Second Bucket", kind = ConnectionKind.R2, bucket = "r2-bucket"),
                freeStatus,
            )
        }
        // Pro unlocks unlimited saved remote connections
        store.upsertProfileGuarded(
            ConnectionProfile(id = "rem-2", displayName = "Second Bucket", kind = ConnectionKind.R2, bucket = "r2-bucket"),
            validKeyStatus,
        )
        assertEquals(2, store.remoteProfiles().size)
    }

    @Test
    fun `overlapping coroutine inspections cancel prior job cleanly without racing on final state`() = runBlocking {
        val seqCounter = java.util.concurrent.atomic.AtomicLong(0L)
        val activeJob = java.util.concurrent.atomic.AtomicReference<kotlinx.coroutines.Job?>(null)
        val state = java.util.concurrent.atomic.AtomicReference("INIT")
        val firstEntered = CountDownLatch(1)
        val firstCancelled = AtomicBoolean(false)

        fun trigger(name: String, blockForever: Boolean): kotlinx.coroutines.Job {
            val mySeq = seqCounter.incrementAndGet()
            activeJob.getAndSet(null)?.cancel()
            state.set("LOADING:$name")
            val j = launch(Dispatchers.Default) {
                try {
                    val result = LakehouseProjectService.runCancellableBlocking(Dispatchers.IO) { signal ->
                        if (blockForever) {
                            firstEntered.countDown()
                            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
                            while (!signal.isCancelled() && System.nanoTime() < deadline) {
                                Thread.sleep(10)
                            }
                            firstCancelled.set(signal.isCancelled())
                            signal.throwIfCancelled()
                        }
                        "DONE:$name"
                    }
                    if (seqCounter.get() == mySeq) state.set(result)
                } catch (ce: CancellationException) {
                    throw ce
                }
            }
            activeJob.compareAndSet(null, j)
            if (seqCounter.get() != mySeq) j.cancel()
            return j
        }

        val job1 = trigger("slow-first", blockForever = true)
        assertTrue(firstEntered.await(2, TimeUnit.SECONDS))
        val job2 = trigger("fast-second", blockForever = false)
        job1.join()
        job2.join()

        assertTrue(job1.isCancelled, "First overlapping job must be cancelled")
        assertTrue(firstCancelled.get(), "First overlapping job's CancellationSignal must trip")
        assertEquals("DONE:fast-second", state.get())
    }

    private fun findKeytool(): Path {
        val isWin = System.getProperty("os.name").lowercase().contains("win")
        val keytool = Path.of(System.getProperty("java.home"), "bin", if (isWin) "keytool.exe" else "keytool")
        assertTrue(Files.exists(keytool), "Expected keytool at $keytool")
        return keytool
    }

    private fun runKeytool(keytool: Path, vararg args: String) {
        val proc = ProcessBuilder(listOf(keytool.toString()) + args)
            .redirectErrorStream(true)
            .start()
        val out = proc.inputStream.bufferedReader().readText()
        assertEquals(0, proc.waitFor(), "keytool ${args.joinToString(" ")} failed:\n$out")
    }

    private fun handleConnectClient(client: Socket, connectCount: AtomicInteger) {
        client.use { c ->
            val rawIn = c.getInputStream()
            val headerBytes = ArrayList<Byte>()
            var prev4 = 0
            while (true) {
                val b = rawIn.read()
                if (b < 0) return
                headerBytes.add(b.toByte())
                prev4 = (prev4 shl 8) or (b and 0xFF)
                if (prev4 == 0x0D0A0D0A) break
            }
            val headerText = String(headerBytes.toByteArray(), StandardCharsets.US_ASCII)
            val requestLine = headerText.lineSequence().firstOrNull().orEmpty()
            if (!requestLine.startsWith("CONNECT ")) {
                c.getOutputStream().write("HTTP/1.1 405 Method Not Allowed\r\n\r\n".toByteArray())
                return
            }
            val target = requestLine.removePrefix("CONNECT ").substringBefore(' ')
            val host = target.substringBeforeLast(':')
            val port = target.substringAfterLast(':').toInt()
            connectCount.incrementAndGet()

            Socket(host, port).use { upstream ->
                val clientOut = c.getOutputStream()
                clientOut.write("HTTP/1.1 200 Connection Established\r\n\r\n".toByteArray(StandardCharsets.US_ASCII))
                clientOut.flush()

                val t1 = thread(isDaemon = true) {
                    runCatching { rawIn.copyTo(upstream.getOutputStream()) }
                    runCatching { upstream.shutdownOutput() }
                }
                runCatching { upstream.getInputStream().copyTo(clientOut) }
                runCatching { c.shutdownOutput() }
                t1.join(2000)
            }
        }
    }
}
