package com.lakehouselens.storage

import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider
import software.amazon.awssdk.auth.credentials.AwsCredentialsProviderChain
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider
import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider
import software.amazon.awssdk.auth.credentials.ProfileProviderCredentialsContext
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.auth.credentials.SystemPropertyCredentialsProvider
import software.amazon.awssdk.auth.token.credentials.SdkTokenProvider
import software.amazon.awssdk.core.ResponseInputStream
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation
import software.amazon.awssdk.http.SdkHttpClient
import software.amazon.awssdk.http.TlsTrustManagersProvider
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient
import software.amazon.awssdk.profiles.Profile
import software.amazon.awssdk.profiles.ProfileFile
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.S3Configuration
import software.amazon.awssdk.services.s3.model.GetObjectRequest
import software.amazon.awssdk.services.s3.model.HeadObjectRequest
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request
import software.amazon.awssdk.services.s3.model.NoSuchKeyException
import software.amazon.awssdk.services.s3.model.S3Exception
import software.amazon.awssdk.services.sso.SsoClient
import software.amazon.awssdk.services.sso.auth.SsoProfileCredentialsProviderFactory
import software.amazon.awssdk.services.ssooidc.SsoOidcClient
import software.amazon.awssdk.services.ssooidc.SsoOidcProfileTokenProviderFactory
import software.amazon.awssdk.services.ssooidc.SsoOidcTokenProvider
import software.amazon.awssdk.services.sts.StsClient
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.net.URI
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.locks.ReentrantLock
import javax.net.ssl.TrustManager
import kotlin.concurrent.withLock
import kotlin.math.max
import kotlin.math.min

enum class S3AuthMode {
    DEFAULT_CHAIN,
    PROFILE,
    STATIC_KEYS,
    ANONYMOUS,
}

data class S3StorageConfig(
    val bucket: String,
    val prefix: String = "",
    val region: String = "us-east-1",
    val endpoint: String? = null,
    val forcePathStyle: Boolean = false,
    val authMode: S3AuthMode = S3AuthMode.DEFAULT_CHAIN,
    val profileName: String? = null,
    val accessKeyId: String? = null,
    val secretAccessKey: String? = null,
    val sessionToken: String? = null,
    val readaheadBytes: Int = 2 * 1024 * 1024,
    val footerCacheBytes: Int = 1024 * 1024,
    val maxSliceCacheBytes: Long = 32L * 1024L * 1024L,
    val connectTimeoutMs: Long = 15_000L,
    val readTimeoutMs: Long = 60_000L,
    val profileFileOverride: Path? = null,
    val stsEndpointOverride: String? = null,
) {
    fun normalizedPrefix(): String = prefix.trim().trim('/')

    fun rootUri(): String {
        val p = normalizedPrefix()
        return if (p.isEmpty()) "s3://$bucket" else "s3://$bucket/$p"
    }

    companion object {
        fun forCloudflareR2(
            accountEndpoint: String,
            bucket: String,
            prefix: String = "",
            accessKeyId: String,
            secretAccessKey: String,
        ): S3StorageConfig = S3StorageConfig(
            bucket = bucket,
            prefix = prefix,
            region = "auto",
            endpoint = accountEndpoint,
            forcePathStyle = false,
            authMode = S3AuthMode.STATIC_KEYS,
            accessKeyId = accessKeyId,
            secretAccessKey = secretAccessKey,
        )

        fun forMinIO(
            endpoint: String,
            bucket: String,
            prefix: String = "",
            accessKeyId: String,
            secretAccessKey: String,
            region: String = "us-east-1",
        ): S3StorageConfig = S3StorageConfig(
            bucket = bucket,
            prefix = prefix,
            region = region,
            endpoint = endpoint,
            forcePathStyle = true,
            authMode = S3AuthMode.STATIC_KEYS,
            accessKeyId = accessKeyId,
            secretAccessKey = secretAccessKey,
        )
    }
}

data class S3ObjectMeta(
    val sizeBytes: Long,
    val etag: String? = null,
    val lastModifiedEpochMs: Long? = null,
) {
    fun toFingerprint(): String = "${etag.orEmpty()}:$sizeBytes:${lastModifiedEpochMs ?: 0L}"
}

class StorageAccessDeniedException(message: String, cause: Throwable? = null) : RuntimeException(message, cause)

class StorageThrottledException(message: String, cause: Throwable? = null) : RuntimeException(message, cause)

/**
 * Low-level transport abstraction over S3 object operations so unit tests can verify
 * readahead buffering, LRU caching, ETag invalidation, and checksum/proxy behavior deterministically.
 */
interface S3Transport : AutoCloseable {
    fun headSize(bucket: String, key: String): Long?
    fun headMetadata(bucket: String, key: String): S3ObjectMeta? =
        headSize(bucket, key)?.let { S3ObjectMeta(sizeBytes = it) }

    fun getObjectBytes(bucket: String, key: String, cancellation: CancellationSignal): ByteArray
    fun getObjectRange(bucket: String, key: String, startInclusive: Long, endInclusive: Long, cancellation: CancellationSignal): ByteArray
    fun getObjectStream(bucket: String, key: String, cancellation: CancellationSignal): InputStream
    fun listObjects(bucket: String, prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry>
}

/**
 * Owns an [S3Client] together with every auxiliary STS / SSO / OIDC client, credentials provider,
 * and shared [SdkHttpClient] so closing storage deterministically releases background refresh threads.
 */
class BuiltS3ClientHandle(
    val s3Client: S3Client,
    private val closeables: List<AutoCloseable> = emptyList(),
) : AutoCloseable {
    override fun close() {
        runCatching { s3Client.close() }
        for (c in closeables.asReversed()) {
            runCatching { c.close() }
        }
    }
}

class AwsSdkS3Transport(
    private val client: S3Client,
    private val rootPrefix: String,
    private val maxThrottleRetries: Int = 3,
    private val baseRetryDelayMs: Long = 100L,
    private val managedHandle: AutoCloseable? = null,
) : S3Transport {

    constructor(clientHandle: BuiltS3ClientHandle, rootPrefix: String, maxThrottleRetries: Int = 3, baseRetryDelayMs: Long = 100L) :
        this(clientHandle.s3Client, rootPrefix, maxThrottleRetries, baseRetryDelayMs, clientHandle)

    override fun headSize(bucket: String, key: String): Long? = headMetadata(bucket, key)?.sizeBytes

    override fun headMetadata(bucket: String, key: String): S3ObjectMeta? {
        return withErrorMapping(bucket, key, CancellationSignal.None) {
            try {
                val resp = client.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build())
                S3ObjectMeta(
                    sizeBytes = resp.contentLength() ?: 0L,
                    etag = resp.eTag(),
                    lastModifiedEpochMs = resp.lastModified()?.toEpochMilli(),
                )
            } catch (_: NoSuchKeyException) {
                null
            } catch (e: S3Exception) {
                if (e.statusCode() == 404) null else throw e
            }
        }
    }

    override fun getObjectBytes(bucket: String, key: String, cancellation: CancellationSignal): ByteArray {
        return withErrorMapping(bucket, key, cancellation) {
            cancellation.throwIfCancelled()
            val req = GetObjectRequest.builder().bucket(bucket).key(key).build()
            client.getObject(req).use { stream ->
                readStreamCancellable(stream, cancellation)
            }
        }
    }

    override fun getObjectRange(
        bucket: String,
        key: String,
        startInclusive: Long,
        endInclusive: Long,
        cancellation: CancellationSignal,
    ): ByteArray {
        return withErrorMapping(bucket, key, cancellation) {
            cancellation.throwIfCancelled()
            val req = GetObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .range("bytes=$startInclusive-$endInclusive")
                .build()
            client.getObject(req).use { stream ->
                readStreamCancellable(stream, cancellation)
            }
        }
    }

    override fun getObjectStream(bucket: String, key: String, cancellation: CancellationSignal): InputStream {
        return withErrorMapping(bucket, key, cancellation) {
            cancellation.throwIfCancelled()
            val req = GetObjectRequest.builder().bucket(bucket).key(key).build()
            client.getObject(req)
        }
    }

    override fun listObjects(
        bucket: String,
        prefix: String,
        maxEntries: Int,
        cancellation: CancellationSignal,
    ): List<StorageEntry> {
        val results = ArrayList<StorageEntry>()
        var continuationToken: String? = null
        val normalizedListPrefix = prefix.trimStart('/')
        val rootPrefixWithSlash = if (rootPrefix.isEmpty()) "" else "$rootPrefix/"

        do {
            cancellation.throwIfCancelled()
            val remaining = (maxEntries - results.size).coerceAtLeast(1)
            val pageMax = min(1000, remaining)
            val reqBuilder = ListObjectsV2Request.builder()
                .bucket(bucket)
                .prefix(normalizedListPrefix)
                .maxKeys(pageMax)
            if (continuationToken != null) {
                reqBuilder.continuationToken(continuationToken)
            }
            val resp = withErrorMapping(bucket, normalizedListPrefix, cancellation) {
                client.listObjectsV2(reqBuilder.build())
            }
            for (obj in resp.contents()) {
                cancellation.throwIfCancelled()
                val fullKey = obj.key()
                val relPath = if (rootPrefixWithSlash.isNotEmpty() && fullKey.startsWith(rootPrefixWithSlash)) {
                    fullKey.removePrefix(rootPrefixWithSlash)
                } else {
                    fullKey
                }
                val name = relPath.substringAfterLast('/')
                results += StorageEntry(
                    path = relPath,
                    name = name,
                    sizeBytes = obj.size() ?: 0L,
                    isDirectory = fullKey.endsWith("/"),
                )
                if (results.size >= maxEntries) break
            }
            continuationToken = if (resp.isTruncated == true && results.size < maxEntries) {
                resp.nextContinuationToken()
            } else {
                null
            }
        } while (continuationToken != null)

        return results
    }

    private inline fun <T> withErrorMapping(
        bucket: String,
        key: String,
        cancellation: CancellationSignal,
        block: () -> T,
    ): T {
        var attempt = 0
        while (true) {
            cancellation.throwIfCancelled()
            try {
                return block()
            } catch (e: S3Exception) {
                val status = e.statusCode()
                if (status == 403) {
                    throw StorageAccessDeniedException(
                        "S3 Access Denied (403) reading s3://$bucket/$key — verify IAM permissions (s3:GetObject, s3:ListBucket) or AWS SSO session.",
                        e,
                    )
                }
                if (status == 404) {
                    throw NoSuchElementException("S3 object not found (404): s3://$bucket/$key")
                }
                val isThrottle = status == 429 || status == 503 || e.isThrottlingException
                if (isThrottle && attempt < maxThrottleRetries) {
                    attempt++
                    val sleepMs = baseRetryDelayMs * (1L shl (attempt - 1))
                    Thread.sleep(sleepMs)
                    continue
                }
                if (isThrottle) {
                    throw StorageThrottledException(
                        "S3 throttled ($status) reading s3://$bucket/$key after $attempt retries.",
                        e,
                    )
                }
                throw e
            }
        }
    }

    override fun close() {
        managedHandle?.close() ?: runCatching { client.close() }
    }

    private fun readStreamCancellable(stream: InputStream, cancellation: CancellationSignal): ByteArray {
        val buffer = ByteArray(16 * 1024)
        val out = ByteArrayOutputStream()
        val abortRegistration = cancellation.onCancel {
            runCatching {
                if (stream is ResponseInputStream<*>) stream.abort() else stream.close()
            }
        }
        try {
            while (true) {
                cancellation.throwIfCancelled()
                val n = try {
                    stream.read(buffer)
                } catch (e: IOException) {
                    cancellation.throwIfCancelled()
                    throw e
                }
                if (n < 0) break
                out.write(buffer, 0, n)
            }
            return out.toByteArray()
        } finally {
            abortRegistration.close()
        }
    }

    companion object {
        /**
         * Builds a shared [UrlConnectionHttpClient] + [S3Client] + explicit STS/SSO/OIDC
         * credentials providers sharing the exact same proxy- and corporate-CA-aware HTTP client,
         * and registers every [AutoCloseable] resource for deterministic shutdown.
         */
        fun buildClientHandle(
            config: S3StorageConfig,
            trustManagersProvider: (() -> Array<TrustManager>)? = null,
        ): BuiltS3ClientHandle {
            val closeables = ArrayList<AutoCloseable>()

            val httpBuilder = UrlConnectionHttpClient.builder()
                .connectionTimeout(Duration.ofMillis(config.connectTimeoutMs.coerceAtLeast(500L)))
                .socketTimeout(Duration.ofMillis(config.readTimeoutMs.coerceAtLeast(1000L)))
            if (trustManagersProvider != null) {
                httpBuilder.tlsTrustManagersProvider(TlsTrustManagersProvider { trustManagersProvider() })
            }
            val sharedHttpClient: SdkHttpClient = httpBuilder.build()
            closeables += sharedHttpClient

            val s3Config = S3Configuration.builder()
                .pathStyleAccessEnabled(config.forcePathStyle)
                .build()

            val region = Region.of(config.region.ifBlank { "us-east-1" })
            val credsProvider = buildCredentialsProvider(
                config = config,
                defaultRegion = region,
                sharedHttpClient = sharedHttpClient,
                closeables = closeables,
            )

            val builder = S3Client.builder()
                .httpClient(sharedHttpClient)
                .region(region)
                .serviceConfiguration(s3Config)
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .credentialsProvider(credsProvider)

            val endpoint = config.endpoint?.trim()?.takeIf { it.isNotEmpty() }
            if (endpoint != null) {
                builder.endpointOverride(URI.create(endpoint))
            }

            return BuiltS3ClientHandle(s3Client = builder.build(), closeables = closeables)
        }

        fun buildS3Client(
            config: S3StorageConfig,
            trustManagersProvider: (() -> Array<TrustManager>)? = null,
        ): S3Client = buildClientHandle(config, trustManagersProvider).s3Client

        private fun buildCredentialsProvider(
            config: S3StorageConfig,
            defaultRegion: Region,
            sharedHttpClient: SdkHttpClient,
            closeables: MutableList<AutoCloseable>,
        ): AwsCredentialsProvider = when (config.authMode) {
            S3AuthMode.DEFAULT_CHAIN -> {
                val providers = ArrayList<AwsCredentialsProvider>()
                providers += EnvironmentVariableCredentialsProvider.create()
                providers += SystemPropertyCredentialsProvider.create()
                buildProfileCredentialsProvider(
                    profileName = config.profileName?.trim()?.takeIf { it.isNotEmpty() },
                    defaultRegion = defaultRegion,
                    config = config,
                    sharedHttpClient = sharedHttpClient,
                    closeables = closeables,
                )?.let { providers += it }
                val defaultChain = DefaultCredentialsProvider.builder().build()
                closeables += defaultChain
                providers += defaultChain
                AwsCredentialsProviderChain.builder()
                    .credentialsProviders(providers)
                    .build()
                    .also { closeables += it }
            }

            S3AuthMode.PROFILE -> {
                val targetProfile = config.profileName?.trim()?.takeIf { it.isNotEmpty() } ?: "default"
                buildProfileCredentialsProvider(
                    profileName = targetProfile,
                    defaultRegion = defaultRegion,
                    config = config,
                    sharedHttpClient = sharedHttpClient,
                    closeables = closeables,
                ) ?: run {
                    val fallback = ProfileCredentialsProvider.builder()
                        .profileName(targetProfile)
                        .build()
                    closeables += fallback
                    fallback
                }
            }

            S3AuthMode.STATIC_KEYS -> {
                val access = config.accessKeyId ?: ""
                val secret = config.secretAccessKey ?: ""
                val token = config.sessionToken?.takeIf { it.isNotBlank() }
                val creds = if (token != null) {
                    AwsSessionCredentials.create(access, secret, token)
                } else {
                    AwsBasicCredentials.create(access, secret)
                }
                StaticCredentialsProvider.create(creds)
            }

            S3AuthMode.ANONYMOUS -> AnonymousCredentialsProvider.create()
        }

        private fun loadProfileFile(config: S3StorageConfig): ProfileFile {
            val override = config.profileFileOverride
            if (override != null && Files.exists(override)) {
                return ProfileFile.builder()
                    .content(override)
                    .type(ProfileFile.Type.CONFIGURATION)
                    .build()
            }
            return runCatching { ProfileFile.defaultProfileFile() }.getOrElse { ProfileFile.builder().content("").type(ProfileFile.Type.CONFIGURATION).build() }
        }

        private fun buildProfileCredentialsProvider(
            profileName: String?,
            defaultRegion: Region,
            config: S3StorageConfig,
            sharedHttpClient: SdkHttpClient,
            closeables: MutableList<AutoCloseable>,
            visitedProfiles: Set<String> = emptySet(),
        ): AwsCredentialsProvider? {
            val resolvedName = profileName ?: "default"
            if (resolvedName in visitedProfiles) return null

            val profileFile = loadProfileFile(config)
            val profile = profileFile.profile(resolvedName).orElse(null) ?: return null
            val profileRegion = profile.property("region").orElse(null)?.let { Region.of(it) } ?: defaultRegion

            // 1. Static credentials in profile
            val ak = profile.property("aws_access_key_id").orElse(null)
            val sk = profile.property("aws_secret_access_key").orElse(null)
            if (!ak.isNullOrBlank() && !sk.isNullOrBlank()) {
                val st = profile.property("aws_session_token").orElse(null)
                val creds = if (!st.isNullOrBlank()) AwsSessionCredentials.create(ak, sk, st) else AwsBasicCredentials.create(ak, sk)
                return StaticCredentialsProvider.create(creds)
            }

            // 2. STS AssumeRole profile wired explicitly with sharedHttpClient
            val roleArn = profile.property("role_arn").orElse(null)
            if (!roleArn.isNullOrBlank()) {
                val sourceName = profile.property("source_profile").orElse(null)
                val sourceCreds = if (!sourceName.isNullOrBlank()) {
                    buildProfileCredentialsProvider(
                        profileName = sourceName,
                        defaultRegion = profileRegion,
                        config = config,
                        sharedHttpClient = sharedHttpClient,
                        closeables = closeables,
                        visitedProfiles = visitedProfiles + resolvedName,
                    )
                } else {
                    null
                } ?: AwsCredentialsProviderChain.of(
                    EnvironmentVariableCredentialsProvider.create(),
                    SystemPropertyCredentialsProvider.create(),
                )

                val stsBuilder = StsClient.builder()
                    .httpClient(sharedHttpClient)
                    .region(profileRegion)
                    .credentialsProvider(sourceCreds)
                config.stsEndpointOverride?.trim()?.takeIf { it.isNotEmpty() }?.let {
                    stsBuilder.endpointOverride(URI.create(it))
                }
                val stsClient = stsBuilder.build()
                closeables += stsClient

                val sessionName = profile.property("role_session_name").orElse("lakehouse-lens")
                val externalId = profile.property("external_id").orElse(null)
                val reqBuilder = AssumeRoleRequest.builder()
                    .roleArn(roleArn)
                    .roleSessionName(sessionName)
                if (!externalId.isNullOrBlank()) reqBuilder.externalId(externalId)

                val stsProvider = StsAssumeRoleCredentialsProvider.builder()
                    .stsClient(stsClient)
                    .refreshRequest(reqBuilder.build())
                    .asyncCredentialUpdateEnabled(false)
                    .build()
                closeables += stsProvider
                return stsProvider
            }

            // 3. IAM Identity Center SSO profile wired explicitly with sharedHttpClient
            val ssoSessionName = profile.property("sso_session").orElse(null)
            val ssoStartUrl = profile.property("sso_start_url").orElse(null)
            if (!ssoSessionName.isNullOrBlank() || !ssoStartUrl.isNullOrBlank()) {
                val sessionSection = ssoSessionName?.let {
                    profileFile.getSection("sso-session", it).orElse(null)
                }
                val ssoRegionStr = profile.property("sso_region").orElse(null)
                    ?: sessionSection?.property("sso_region")?.orElse(null)
                    ?: profileRegion.id()
                val ssoRegion = Region.of(ssoRegionStr)

                val ssoClient = SsoClient.builder()
                    .httpClient(sharedHttpClient)
                    .region(ssoRegion)
                    .credentialsProvider(AnonymousCredentialsProvider.create())
                    .build()
                closeables += ssoClient

                val tokenProvider: SdkTokenProvider = if (!ssoSessionName.isNullOrBlank()) {
                    val ssoOidcClient = SsoOidcClient.builder()
                        .httpClient(sharedHttpClient)
                        .region(ssoRegion)
                        .credentialsProvider(AnonymousCredentialsProvider.create())
                        .build()
                    closeables += ssoOidcClient
                    val oidcProvider = SsoOidcTokenProvider.builder()
                        .ssoOidcClient(ssoOidcClient)
                        .sessionName(ssoSessionName)
                        .asyncTokenUpdateEnabled(false)
                        .build()
                    if (oidcProvider is AutoCloseable) closeables += oidcProvider
                    oidcProvider
                } else {
                    val legacyFactory = SsoOidcProfileTokenProviderFactory().create(profileFile, profile)
                    if (legacyFactory is AutoCloseable) closeables += legacyFactory
                    legacyFactory
                }

                val ctx = ProfileProviderCredentialsContext.builder()
                    .profile(profile)
                    .profileFile(profileFile)
                    .build()
                val ssoCredsProvider = SsoProfileCredentialsProviderFactory().create(ctx, tokenProvider, ssoClient)
                if (ssoCredsProvider is AutoCloseable) closeables += ssoCredsProvider
                return ssoCredsProvider
            }

            // Fallback to standard ProfileCredentialsProvider with explicit close tracking
            val standard = ProfileCredentialsProvider.builder()
                .profileFile(profileFile)
                .profileName(resolvedName)
                .build()
            closeables += standard
            return standard
        }
    }
}

/**
 * Byte-bounded, thread-safe access-ordered LRU cache storing ranged S3 slices across keys
 * and multiple non-overlapping slices per key (eliminating thrashing on scattered reads).
 */
internal class BoundedRangeSliceCache(
    private val maxTotalBytes: Long,
) {
    private data class SliceKey(
        val key: String,
        val startOffset: Long,
    )

    private val lock = ReentrantLock()
    private val slices = LinkedHashMap<SliceKey, ByteArray>(64, 0.75f, true)
    private val offsetsByKey = HashMap<String, LinkedHashSet<Long>>()
    private var totalBytes: Long = 0L

    fun findCoveringSlice(objectKey: String, offset: Long, length: Int): ByteArray? = lock.withLock {
        val offsets = offsetsByKey[objectKey] ?: return@withLock null
        for (start in offsets) {
            val sliceKey = SliceKey(objectKey, start)
            val data = slices[sliceKey] ?: continue
            if (offset >= start && (offset + length) <= (start + data.size)) {
                val from = (offset - start).toInt()
                val available = (data.size - from).coerceAtLeast(0)
                val count = min(length, available)
                return@withLock data.copyOfRange(from, from + count)
            }
        }
        null
    }

    fun put(objectKey: String, startOffset: Long, data: ByteArray) {
        if (maxTotalBytes <= 0L || data.size.toLong() > maxTotalBytes) return
        lock.withLock {
            val sliceKey = SliceKey(objectKey, startOffset)
            val prev = slices.remove(sliceKey)
            if (prev != null) {
                totalBytes = (totalBytes - prev.size).coerceAtLeast(0L)
            }
            slices[sliceKey] = data
            offsetsByKey.getOrPut(objectKey) { LinkedHashSet() } += startOffset
            totalBytes += data.size

            val it = slices.entries.iterator()
            while (totalBytes > maxTotalBytes && it.hasNext()) {
                val eldest = it.next()
                it.remove()
                totalBytes = (totalBytes - eldest.value.size).coerceAtLeast(0L)
                offsetsByKey[eldest.key.key]?.let { set ->
                    set.remove(eldest.key.startOffset)
                    if (set.isEmpty()) offsetsByKey.remove(eldest.key.key)
                }
            }
        }
    }

    fun totalCachedBytes(): Long = lock.withLock { totalBytes }
}

/**
 * S3 / MinIO / Cloudflare R2 implementation of [TableStorage] featuring:
 * - Strictly `url-connection-client` shared across S3, STS, and SSO clients
 * - Byte-bounded LRU ranged GET readahead + footer caching supporting scattered reads per key
 * - ETag/size-fingerprinted immutable disk caching (immune to stale Delta commits)
 * - Rebased path support for replicated/renamed prefixes and deterministic resource cleanup
 */
class S3CompatibleStorage(
    val config: S3StorageConfig,
    override val diskCache: DiskMetadataCache? = null,
    override val pathRebaser: PathRebaser = PathRebaser(config.rootUri()),
    trustManagersProvider: (() -> Array<TrustManager>)? = null,
    private val transport: S3Transport = AwsSdkS3Transport(
        AwsSdkS3Transport.buildClientHandle(config, trustManagersProvider),
        config.normalizedPrefix(),
    ),
    private val ownsTransport: Boolean = true,
) : TableStorage {

    override val rootUri: String = config.rootUri()
    override val scopeKey: String = "s3:${config.endpoint ?: "aws"}:${config.bucket}/${config.normalizedPrefix()}"

    private val metaCache = ConcurrentHashMap<String, S3ObjectMeta>()
    internal val sliceCache = BoundedRangeSliceCache(config.maxSliceCacheBytes)
    private val volatileTempFiles = CopyOnWriteArrayList<Path>()

    override fun withRecordedLocations(recordedLocations: List<String>): TableStorage =
        S3CompatibleStorage(
            config = config,
            diskCache = diskCache,
            pathRebaser = pathRebaser.withAdditionalLocations(recordedLocations),
            transport = transport,
            ownsTransport = false,
        )

    private fun headMetaCached(key: String): S3ObjectMeta? {
        metaCache[key]?.let { return it }
        val meta = transport.headMetadata(config.bucket, key)
        if (meta != null) metaCache[key] = meta
        return meta
    }

    private fun contentFingerprintFor(rel: String, key: String): String? {
        if (diskCache == null) return null
        if (DiskMetadataCache.isGloballyImmutableUuidArtifact(rel)) return null
        if (!DiskMetadataCache.isVersionedDeltaArtifact(rel)) return null
        return runCatching { headMetaCached(key)?.toFingerprint() }.getOrNull()
    }

    override fun readBytes(path: String, cancellation: CancellationSignal): ByteArray {
        cancellation.throwIfCancelled()
        val rel = pathRebaser.toRelative(path)
        val key = resolveKey(rel)
        val cache = diskCache
        return if (cache != null) {
            val fp = contentFingerprintFor(rel, key)
            cache.getOrLoadBytes(scopeKey, rel, contentFingerprint = fp) {
                transport.getObjectBytes(config.bucket, key, cancellation)
            }
        } else {
            transport.getObjectBytes(config.bucket, key, cancellation)
        }
    }

    override fun readRange(path: String, offset: Long, length: Int, cancellation: CancellationSignal): ByteArray {
        cancellation.throwIfCancelled()
        if (length <= 0) return ByteArray(0)
        val rel = pathRebaser.toRelative(path)
        val key = resolveKey(rel)
        val fp = contentFingerprintFor(rel, key)
        val cachedLocal = diskCache?.getCachedPath(scopeKey, rel, contentFingerprint = fp)
        if (cachedLocal != null) {
            return LocalFileStorage(cachedLocal.parent).readRange(cachedLocal.toString(), offset, length, cancellation)
        }

        val totalSize = fileSize(path, cancellation)
        if (offset >= totalSize) return ByteArray(0)
        val clampedLen = min(length.toLong(), totalSize - offset).toInt()

        sliceCache.findCoveringSlice(key, offset, clampedLen)?.let { return it }

        // Tail/footer read heuristic: cache tail in one GET
        val footerWindow = config.footerCacheBytes.toLong().coerceAtLeast(clampedLen.toLong())
        val footerBoundary = max(0L, totalSize - footerWindow)
        if (offset >= footerBoundary) {
            val end = totalSize - 1
            val fetched = transport.getObjectRange(config.bucket, key, footerBoundary, end, cancellation)
            sliceCache.put(key, footerBoundary, fetched)
            return copyRange(fetched, footerBoundary, offset, clampedLen)
        }

        // Forward readahead window stored without evicting non-overlapping slices of the same key
        val windowSize = max(config.readaheadBytes, clampedLen)
        val end = min(totalSize - 1, offset + windowSize - 1)
        val fetched = transport.getObjectRange(config.bucket, key, offset, end, cancellation)
        sliceCache.put(key, offset, fetched)
        return copyRange(fetched, offset, offset, clampedLen)
    }

    override fun fileSize(path: String, cancellation: CancellationSignal): Long {
        cancellation.throwIfCancelled()
        val key = resolveKey(pathRebaser.toRelative(path))
        return headMetaCached(key)?.sizeBytes
            ?: throw NoSuchElementException("Object not found: s3://${config.bucket}/$key")
    }

    override fun exists(path: String, cancellation: CancellationSignal): Boolean {
        cancellation.throwIfCancelled()
        val rel = pathRebaser.toRelative(path)
        val key = resolveKey(rel)
        if (DiskMetadataCache.isGloballyImmutableUuidArtifact(rel) &&
            diskCache?.getCachedPath(scopeKey, rel) != null
        ) {
            return true
        }
        val meta = transport.headMetadata(config.bucket, key)
        if (meta != null) {
            metaCache[key] = meta
            return true
        }
        return false
    }

    override fun list(prefix: String, cancellation: CancellationSignal): List<StorageEntry> =
        listLimited(prefix, maxEntries = Int.MAX_VALUE, cancellation = cancellation)

    override fun listLimited(prefix: String, maxEntries: Int, cancellation: CancellationSignal): List<StorageEntry> {
        cancellation.throwIfCancelled()
        val keyPrefix = resolveKey(pathRebaser.toRelative(prefix)).let {
            if (it.isEmpty() || it.endsWith("/")) it else "$it/"
        }
        return transport.listObjects(config.bucket, keyPrefix, maxEntries, cancellation)
    }

    override fun openStream(path: String, cancellation: CancellationSignal): InputStream {
        cancellation.throwIfCancelled()
        val rel = pathRebaser.toRelative(path)
        val key = resolveKey(rel)
        val fp = contentFingerprintFor(rel, key)
        val cached = diskCache?.getCachedPath(scopeKey, rel, contentFingerprint = fp)
        if (cached != null) {
            return Files.newInputStream(cached)
        }
        return transport.getObjectStream(config.bucket, key, cancellation)
    }

    override fun materializeLocalFile(path: String, cancellation: CancellationSignal): Path {
        cancellation.throwIfCancelled()
        val rel = pathRebaser.toRelative(path)
        val key = resolveKey(rel)
        val cache = diskCache
        if (cache != null) {
            val fp = contentFingerprintFor(rel, key)
            return cache.getOrLoadFile(
                scopeKey = scopeKey,
                logicalPath = rel,
                contentFingerprint = fp,
                onVolatileTempCreated = { volatileTempFiles.add(it) },
            ) { dest ->
                downloadStreamToPath(key, dest, cancellation)
            }
        }
        val tmp = Files.createTempFile("lakehouse-s3-", ".bin")
        tmp.toFile().deleteOnExit()
        volatileTempFiles.add(tmp)
        downloadStreamToPath(key, tmp, cancellation)
        return tmp
    }

    private fun downloadStreamToPath(key: String, dest: Path, cancellation: CancellationSignal) {
        transport.getObjectStream(config.bucket, key, cancellation).use { input ->
            val abortRegistration = cancellation.onCancel {
                runCatching {
                    if (input is ResponseInputStream<*>) input.abort() else input.close()
                }
            }
            try {
                Files.newOutputStream(dest).use { out ->
                    val buf = ByteArray(32 * 1024)
                    while (true) {
                        cancellation.throwIfCancelled()
                        val n = try {
                            input.read(buf)
                        } catch (e: IOException) {
                            cancellation.throwIfCancelled()
                            throw e
                        }
                        if (n < 0) break
                        out.write(buf, 0, n)
                    }
                }
            } finally {
                abortRegistration.close()
            }
        }
    }

    override fun close() {
        for (tmp in volatileTempFiles) {
            runCatching { Files.deleteIfExists(tmp) }
        }
        volatileTempFiles.clear()
        if (ownsTransport) {
            transport.close()
        }
    }

    internal fun resolveKey(relativeOrPath: String): String {
        val clean = relativeOrPath.trim()
        if (clean.startsWith("s3://", ignoreCase = true) ||
            clean.startsWith("s3a://", ignoreCase = true) ||
            clean.startsWith("s3n://", ignoreCase = true)
        ) {
            val withoutScheme = clean.substringAfter("://")
            val bucketPart = withoutScheme.substringBefore('/')
            val keyPart = withoutScheme.substringAfter('/', "")
            if (bucketPart == config.bucket) {
                return keyPart
            }
        }
        val rootPrefix = config.normalizedPrefix()
        val trimmedRel = clean.trimStart('/')
        return when {
            rootPrefix.isEmpty() -> trimmedRel
            trimmedRel.isEmpty() -> rootPrefix
            trimmedRel.startsWith("$rootPrefix/") -> trimmedRel
            else -> "$rootPrefix/$trimmedRel"
        }
    }

    private fun copyRange(data: ByteArray, sliceStart: Long, offset: Long, length: Int): ByteArray {
        val from = (offset - sliceStart).toInt()
        val available = (data.size - from).coerceAtLeast(0)
        val count = min(length, available)
        return data.copyOfRange(from, from + count)
    }
}
