package com.lakehouselens.plugin

import com.fasterxml.jackson.databind.ObjectMapper
import com.intellij.notification.NotificationGroupManager
import com.intellij.notification.NotificationType
import com.intellij.openapi.actionSystem.ActionManager
import com.intellij.openapi.actionSystem.ActionUiKind
import com.intellij.openapi.actionSystem.AnActionEvent
import com.intellij.openapi.actionSystem.DataContext
import com.intellij.openapi.actionSystem.Presentation
import com.intellij.openapi.actionSystem.ex.ActionUtil
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.application.ModalityState
import com.intellij.openapi.project.Project
import com.intellij.ui.LicensingFacade
import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import java.security.Signature
import java.security.cert.CertPathBuilder
import java.security.cert.CertPathValidator
import java.security.cert.CertStore
import java.security.cert.Certificate
import java.security.cert.CertificateFactory
import java.security.cert.CollectionCertStoreParameters
import java.security.cert.PKIXBuilderParameters
import java.security.cert.TrustAnchor
import java.security.cert.X509CertSelector
import java.security.cert.X509Certificate
import java.util.Base64
import java.util.Date
import java.util.Properties
import kotlin.math.abs

enum class LicenseFeature(val requiresPro: Boolean) {
    // Free tier (plumbing + visualization + top diagnosis + demo onboarding)
    LOCAL_INSPECTION(false),
    SINGLE_REMOTE_CONNECTION(false),
    TIME_SCRUB_HEATMAP(false),
    HEALTH_SCORE_AND_TOP_FINDING(false),
    BASIC_DAG_AND_SCHEMA(false),
    DEMO_LAKEHOUSE_GENERATOR(false),
    GENERIC_SQL_TEMPLATES(false),

    // Pro tier (value-multiplying FinOps, offline data-skipping, diffs, parameterized SQL, multi-connection)
    UNLIMITED_REMOTE_CONNECTIONS(true),
    DATA_SKIPPING_SIMULATOR(true),
    SNAPSHOT_DIFF(true),
    FINOPS_DOLLAR_ESTIMATES(true),
    PARAMETERIZED_MAINTENANCE_SQL(true),
}

class ProLicenseRequiredException(
    val feature: LicenseFeature,
    message: String = "Lakehouse Lens Pro license is required for $feature.",
) : RuntimeException(message)

enum class PluginEdition {
    FREE,
    FREEMIUM,
}

data class LicenseStatus(
    val isProActive: Boolean,
    val licensedTo: String?,
    val isEvaluation: Boolean,
    val detail: String,
    val isFreeEdition: Boolean = false,
)

/**
 * Cryptographic JetBrains Marketplace license verifier modeled after JetBrains' official
 * `CheckLicense.java` template:
 * https://raw.githubusercontent.com/JetBrains/marketplace-makemecoffee-plugin/master/src/main/java/com/company/license/CheckLicense.java
 * (upstream HEAD verified at commit `be502461d636a659bcb1b7eba850e6b8f4d54fce`).
 *
 * Verifies X.509 PKIX chains against JetBrains' official `JetProfile CA` and
 * `License Servers CA` root certificates and validates cryptographic RSA signatures on
 * `key:` (JetBrains Account / offline key), `stamp:` (Floating License Server ticket),
 * and `eval:` (evaluation trial stamp) tokens.
 */
object LicenseGate {

    private const val KEY_PREFIX = "key:"
    private const val STAMP_PREFIX = "stamp:"
    // Legacy/offline trial stamp format retained alongside 2024.3+ signed `key:` trial stamps.
    private const val EVAL_PREFIX = "eval:"
    private const val TIMESTAMP_VALIDITY_PERIOD_MS = 60L * 60L * 1000L
    private const val PRODUCT_PROPS_RESOURCE = "META-INF/lakehouse-product.properties"

    private val mapper = ObjectMapper()

    // Verified byte-for-byte against JetBrains/marketplace-makemecoffee-plugin CheckLicense.java (`be502461d636a659bcb1b7eba850e6b8f4d54fce`).
    internal val DEFAULT_ROOT_CERTIFICATES: List<String> = listOf(
        // JetProfile CA
        "-----BEGIN CERTIFICATE-----\n" +
            "MIIFOzCCAyOgAwIBAgIJANJssYOyg3nhMA0GCSqGSIb3DQEBCwUAMBgxFjAUBgNV\n" +
            "BAMMDUpldFByb2ZpbGUgQ0EwHhcNMTUxMDAyMTEwMDU2WhcNNDUxMDI0MTEwMDU2\n" +
            "WjAYMRYwFAYDVQQDDA1KZXRQcm9maWxlIENBMIICIjANBgkqhkiG9w0BAQEFAAOC\n" +
            "Ag8AMIICCgKCAgEA0tQuEA8784NabB1+T2XBhpB+2P1qjewHiSajAV8dfIeWJOYG\n" +
            "y+ShXiuedj8rL8VCdU+yH7Ux/6IvTcT3nwM/E/3rjJIgLnbZNerFm15Eez+XpWBl\n" +
            "m5fDBJhEGhPc89Y31GpTzW0vCLmhJ44XwvYPntWxYISUrqeR3zoUQrCEp1C6mXNX\n" +
            "EpqIGIVbJ6JVa/YI+pwbfuP51o0ZtF2rzvgfPzKtkpYQ7m7KgA8g8ktRXyNrz8bo\n" +
            "iwg7RRPeqs4uL/RK8d2KLpgLqcAB9WDpcEQzPWegbDrFO1F3z4UVNH6hrMfOLGVA\n" +
            "xoiQhNFhZj6RumBXlPS0rmCOCkUkWrDr3l6Z3spUVgoeea+QdX682j6t7JnakaOw\n" +
            "jzwY777SrZoi9mFFpLVhfb4haq4IWyKSHR3/0BlWXgcgI6w6LXm+V+ZgLVDON52F\n" +
            "LcxnfftaBJz2yclEwBohq38rYEpb+28+JBvHJYqcZRaldHYLjjmb8XXvf2MyFeXr\n" +
            "SopYkdzCvzmiEJAewrEbPUaTllogUQmnv7Rv9sZ9jfdJ/cEn8e7GSGjHIbnjV2ZM\n" +
            "Q9vTpWjvsT/cqatbxzdBo/iEg5i9yohOC9aBfpIHPXFw+fEj7VLvktxZY6qThYXR\n" +
            "Rus1WErPgxDzVpNp+4gXovAYOxsZak5oTV74ynv1aQ93HSndGkKUE/qA/JECAwEA\n" +
            "AaOBhzCBhDAdBgNVHQ4EFgQUo562SGdCEjZBvW3gubSgUouX8bMwSAYDVR0jBEEw\n" +
            "P4AUo562SGdCEjZBvW3gubSgUouX8bOhHKQaMBgxFjAUBgNVBAMMDUpldFByb2Zp\n" +
            "bGUgQ0GCCQDSbLGDsoN54TAMBgNVHRMEBTADAQH/MAsGA1UdDwQEAwIBBjANBgkq\n" +
            "hkiG9w0BAQsFAAOCAgEAjrPAZ4xC7sNiSSqh69s3KJD3Ti4etaxcrSnD7r9rJYpK\n" +
            "BMviCKZRKFbLv+iaF5JK5QWuWdlgA37ol7mLeoF7aIA9b60Ag2OpgRICRG79QY7o\n" +
            "uLviF/yRMqm6yno7NYkGLd61e5Huu+BfT459MWG9RVkG/DY0sGfkyTHJS5xrjBV6\n" +
            "hjLG0lf3orwqOlqSNRmhvn9sMzwAP3ILLM5VJC5jNF1zAk0jrqKz64vuA8PLJZlL\n" +
            "S9TZJIYwdesCGfnN2AETvzf3qxLcGTF038zKOHUMnjZuFW1ba/12fDK5GJ4i5y+n\n" +
            "fDWVZVUDYOPUixEZ1cwzmf9Tx3hR8tRjMWQmHixcNC8XEkVfztID5XeHtDeQ+uPk\n" +
            "X+jTDXbRb+77BP6n41briXhm57AwUI3TqqJFvoiFyx5JvVWG3ZqlVaeU/U9e0gxn\n" +
            "8qyR+ZA3BGbtUSDDs8LDnE67URzK+L+q0F2BC758lSPNB2qsJeQ63bYyzf0du3wB\n" +
            "/gb2+xJijAvscU3KgNpkxfGklvJD/oDUIqZQAnNcHe7QEf8iG2WqaMJIyXZlW3me\n" +
            "0rn+cgvxHPt6N4EBh5GgNZR4l0eaFEV+fxVsydOQYo1RIyFMXtafFBqQl6DDxujl\n" +
            "FeU3FZ+Bcp12t7dlM4E0/sS1XdL47CfGVj4Bp+/VbF862HmkAbd7shs7sDQkHbU=\n" +
            "-----END CERTIFICATE-----",
        // License Servers CA
        "-----BEGIN CERTIFICATE-----\n" +
            "MIIFTDCCAzSgAwIBAgIJAMCrW9HV+hjZMA0GCSqGSIb3DQEBCwUAMB0xGzAZBgNV\n" +
            "BAMMEkxpY2Vuc2UgU2VydmVycyBDQTAgFw0xNjEwMTIxNDMwNTRaGA8yMTE2MTIy\n" +
            "NzE0MzA1NFowHTEbMBkGA1UEAwwSTGljZW5zZSBTZXJ2ZXJzIENBMIICIjANBgkq\n" +
            "hkiG9w0BAQEFAAOCAg8AMIICCgKCAgEAoT7LvHj3JKK2pgc5f02z+xEiJDcvlBi6\n" +
            "fIwrg/504UaMx3xWXAE5CEPelFty+QPRJnTNnSxqKQQmg2s/5tMJpL9lzGwXaV7a\n" +
            "rrcsEDbzV4el5mIXUnk77Bm/QVv48s63iQqUjVmvjQt9SWG2J7+h6X3ICRvF1sQB\n" +
            "yeat/cO7tkpz1aXXbvbAws7/3dXLTgAZTAmBXWNEZHVUTcwSg2IziYxL8HRFOH0+\n" +
            "GMBhHqa0ySmF1UTnTV4atIXrvjpABsoUvGxw+qOO2qnwe6ENEFWFz1a7pryVOHXg\n" +
            "P+4JyPkI1hdAhAqT2kOKbTHvlXDMUaxAPlriOVw+vaIjIVlNHpBGhqTj1aqfJpLj\n" +
            "qfDFcuqQSI4O1W5tVPRNFrjr74nDwLDZnOF+oSy4E1/WhL85FfP3IeQAIHdswNMJ\n" +
            "y+RdkPZCfXzSUhBKRtiM+yjpIn5RBY+8z+9yeGocoxPf7l0or3YF4GUpud202zgy\n" +
            "Y3sJqEsZksB750M0hx+vMMC9GD5nkzm9BykJS25hZOSsRNhX9InPWYYIi6mFm8QA\n" +
            "2Dnv8wxAwt2tDNgqa0v/N8OxHglPcK/VO9kXrUBtwCIfZigO//N3hqzfRNbTv/ZO\n" +
            "k9lArqGtcu1hSa78U4fuu7lIHi+u5rgXbB6HMVT3g5GQ1L9xxT1xad76k2EGEi3F\n" +
            "9B+tSrvru70CAwEAAaOBjDCBiTAdBgNVHQ4EFgQUpsRiEz+uvh6TsQqurtwXMd4J\n" +
            "8VEwTQYDVR0jBEYwRIAUpsRiEz+uvh6TsQqurtwXMd4J8VGhIaQfMB0xGzAZBgNV\n" +
            "BAMMEkxpY2Vuc2UgU2VydmVycyBDQYIJAMCrW9HV+hjZMAwGA1UdEwQFMAMBAf8w\n" +
            "CwYDVR0PBAQDAgEGMA0GCSqGSIb3DQEBCwUAA4ICAQCJ9+GQWvBS3zsgPB+1PCVc\n" +
            "oG6FY87N6nb3ZgNTHrUMNYdo7FDeol2DSB4wh/6rsP9Z4FqVlpGkckB+QHCvqU+d\n" +
            "rYPe6QWHIb1kE8ftTnwapj/ZaBtF80NWUfYBER/9c6To5moW63O7q6cmKgaGk6zv\n" +
            "St2IhwNdTX0Q5cib9ytE4XROeVwPUn6RdU/+AVqSOspSMc1WQxkPVGRF7HPCoGhd\n" +
            "vqebbYhpahiMWfClEuv1I37gJaRtsoNpx3f/jleoC/vDvXjAznfO497YTf/GgSM2\n" +
            "LCnVtpPQQ2vQbOfTjaBYO2MpibQlYpbkbjkd5ZcO5U5PGrQpPFrWcylz7eUC3c05\n" +
            "UVeygGIthsA/0hMCioYz4UjWTgi9NQLbhVkfmVQ5lCVxTotyBzoubh3FBz+wq2Qt\n" +
            "iElsBrCMR7UwmIu79UYzmLGt3/gBdHxaImrT9SQ8uqzP5eit54LlGbvGekVdAL5l\n" +
            "DFwPcSB1IKauXZvi1DwFGPeemcSAndy+Uoqw5XGRqE6jBxS7XVI7/4BSMDDRBz1u\n" +
            "a+JMGZXS8yyYT+7HdsybfsZLvkVmc9zVSDI7/MjVPdk6h0sLn+vuPC1bIi5edoNy\n" +
            "PdiG2uPH5eDO6INcisyPpLS4yFKliaO4Jjap7yzLU9pbItoWgCAYa2NpxuxHJ0tB\n" +
            "7tlDFnvaRnQukqSG+VqNWg==\n" +
            "-----END CERTIFICATE-----",
    )

    fun configuredEdition(): PluginEdition {
        System.getProperty("lakehouse.lens.edition")
            ?.trim()
            ?.lowercase()
            ?.let { raw ->
                when (raw) {
                    "free" -> return PluginEdition.FREE
                    "freemium" -> return PluginEdition.FREEMIUM
                }
            }
        val stream = LicenseGate::class.java.classLoader
            ?.getResourceAsStream(PRODUCT_PROPS_RESOURCE)
        if (stream != null) {
            stream.use { input ->
                val props = Properties()
                props.load(input)
                when (props.getProperty("edition")?.trim()?.lowercase()) {
                    "free" -> return PluginEdition.FREE
                    "freemium" -> return PluginEdition.FREEMIUM
                }
            }
        }
        return if (configuredProductCode() != null) PluginEdition.FREEMIUM else PluginEdition.FREE
    }

    fun configuredProductCode(): String? {
        System.getProperty("lakehouse.lens.productCode")
            ?.trim()
            ?.takeIf { it.isNotEmpty() }
            ?.let { return it }
        val stream = LicenseGate::class.java.classLoader
            ?.getResourceAsStream(PRODUCT_PROPS_RESOURCE)
            ?: return null
        return stream.use { input ->
            val props = Properties()
            props.load(input)
            props.getProperty("code")?.trim()?.takeIf { it.isNotEmpty() }
        }
    }

    fun currentStatus(
        productCode: String? = configuredProductCode(),
        facade: LicensingFacade? = LicensingFacade.getInstance(),
        edition: PluginEdition = if (productCode.isNullOrBlank()) configuredEdition() else PluginEdition.FREEMIUM,
    ): LicenseStatus = currentStatus(
        productCode = productCode,
        facade = facade,
        rootCertificatesPem = DEFAULT_ROOT_CERTIFICATES,
        nowMillis = System.currentTimeMillis(),
        edition = edition,
    )

    internal fun currentStatus(
        productCode: String? = configuredProductCode(),
        facade: LicensingFacade? = LicensingFacade.getInstance(),
        rootCertificatesPem: List<String> = DEFAULT_ROOT_CERTIFICATES,
        nowMillis: Long = System.currentTimeMillis(),
        edition: PluginEdition = if (productCode.isNullOrBlank()) configuredEdition() else PluginEdition.FREEMIUM,
    ): LicenseStatus {
        val app = ApplicationManager.getApplication()
        if (app != null && app.isInternal &&
            System.getProperty("lakehouse.lens.devLicenseMode").equals("pro", ignoreCase = true)
        ) {
            return LicenseStatus(
                isProActive = true,
                licensedTo = "Internal Sandbox (Dev Pro Mode)",
                isEvaluation = true,
                detail = "Pro Evaluation active (internal IDE sandbox dev mode).",
            )
        }

        if (edition == PluginEdition.FREE && productCode.isNullOrBlank()) {
            return LicenseStatus(
                isProActive = true,
                licensedTo = null,
                isEvaluation = false,
                detail = "Free Edition (all features unlocked).",
                isFreeEdition = true,
            )
        }

        if (productCode.isNullOrBlank()) {
            return LicenseStatus(
                isProActive = false,
                licensedTo = facade?.getLicensedToMessage(),
                isEvaluation = false,
                detail = "Free tier active (Marketplace product code not yet assigned).",
            )
        }

        if (facade == null) {
            return LicenseStatus(
                isProActive = false,
                licensedTo = null,
                isEvaluation = false,
                detail = "Free tier active (JetBrains Marketplace LicensingFacade not initialized).",
            )
        }

        val cstamp = facade.getConfirmationStamp(productCode)?.trim()
        if (cstamp.isNullOrEmpty()) {
            return LicenseStatus(
                isProActive = false,
                licensedTo = facade.getLicensedToMessage(),
                isEvaluation = facade.isEvaluationLicense,
                detail = "Free tier active (no confirmation stamp for $productCode).",
            )
        }

        val now = Date(nowMillis)
        val expiration: Date? = facade.getExpirationDate(productCode)
        val isNotExpired = expiration == null || !expiration.before(now)

        val isEvalStamp = cstamp.startsWith(EVAL_PREFIX)
        val cryptValid = when {
            cstamp.startsWith(KEY_PREFIX) ->
                isKeyValid(cstamp.removePrefix(KEY_PREFIX), rootCertificatesPem)
            cstamp.startsWith(STAMP_PREFIX) ->
                isLicenseServerStampValid(cstamp.removePrefix(STAMP_PREFIX), rootCertificatesPem, nowMillis)
            isEvalStamp ->
                isEvaluationValid(cstamp.removePrefix(EVAL_PREFIX), nowMillis)
            else -> false
        }

        val active = cryptValid && isNotExpired
        val effectiveEvaluation = facade.isEvaluationLicense || isEvalStamp
        val detail = when {
            active && effectiveEvaluation -> "Pro Evaluation active."
            active -> "Pro License active (cryptographically verified)."
            !cryptValid -> "Free tier active (license signature or stamp invalid for $productCode)."
            else -> "Free tier active (Pro license expired on $expiration)."
        }

        return LicenseStatus(
            isProActive = active,
            licensedTo = facade.getLicensedToMessage(),
            isEvaluation = effectiveEvaluation,
            detail = detail,
        )
    }

    fun isFeatureAllowed(
        feature: LicenseFeature,
        status: LicenseStatus = currentStatus(),
    ): Boolean = !feature.requiresPro || status.isProActive

    fun requireFeature(
        feature: LicenseFeature,
        status: LicenseStatus = currentStatus(),
    ) {
        if (!isFeatureAllowed(feature, status)) {
            throw ProLicenseRequiredException(
                feature,
                "Feature ${feature.name} requires Lakehouse Lens Pro (${status.detail}).",
            )
        }
    }

    /**
     * Triggered explicitly on user Pro-feature interaction (never at install/startup) so a
     * user's 30-day Marketplace evaluation trial starts only when they test a Pro capability.
     */
    fun requestLicense(
        productCode: String? = configuredProductCode(),
        message: String? = "Activate Lakehouse Lens Pro or start a 30-day free trial.",
        project: Project? = null,
    ) {
        val app = ApplicationManager.getApplication() ?: return
        if (productCode.isNullOrBlank()) {
            app.invokeLater(
                {
                    NotificationGroupManager.getInstance()
                        .getNotificationGroup("Lakehouse Lens")
                        ?.createNotification(
                            "Lakehouse Lens Pro Trial",
                            "JetBrains Marketplace product code is not configured in this build yet. " +
                                "Once listed on JetBrains Marketplace, clicking any Pro feature opens the 30-day free trial and activation dialog.",
                            NotificationType.INFORMATION,
                        )
                        ?.notify(project)
                },
                ModalityState.nonModal(),
            )
            return
        }
        app.invokeLater(
            {
                val am = ActionManager.getInstance()
                val registerAction = am.getAction("RegisterPlugins") ?: am.getAction("Register") ?: return@invokeLater
                val dataCtx = DataContext { dataId ->
                    when (dataId) {
                        "register.product-descriptor.code" -> productCode
                        "register.message" -> message
                        else -> null
                    }
                }
                val event = AnActionEvent.createEvent(dataCtx, Presentation(), "", ActionUiKind.NONE, null)
                ActionUtil.invokeAction(registerAction, event, null)
            },
            ModalityState.nonModal(),
        )
    }

    private fun isEvaluationValid(expirationTime: String, nowMillis: Long): Boolean {
        val expirationMillis = expirationTime.trim().toLongOrNull() ?: return false
        return nowMillis < expirationMillis
    }

    private fun isKeyValid(key: String, rootCertificatesPem: List<String>): Boolean {
        val licenseParts = key.split('-')
        if (licenseParts.size != 4) return false

        val licenseId = licenseParts[0]
        val licensePartBase64 = licenseParts[1]
        val signatureBase64 = licenseParts[2]
        val certBase64 = licenseParts[3]

        return try {
            val base64 = Base64.getMimeDecoder()
            val cert = createCertificate(
                certBytes = base64.decode(certBase64.toByteArray(StandardCharsets.UTF_8)),
                intermediateCertsBytes = emptyList(),
                rootCertificatesPem = rootCertificatesPem,
                checkValidityAtCurrentDate = false,
                nowMillis = System.currentTimeMillis(),
            )
            val sig = Signature.getInstance("SHA1withRSA")
            sig.initVerify(cert)
            val licenseBytes = base64.decode(licensePartBase64.toByteArray(StandardCharsets.UTF_8))
            sig.update(licenseBytes)
            if (!sig.verify(base64.decode(signatureBase64.toByteArray(StandardCharsets.UTF_8)))) {
                return false
            }
            val json = mapper.readTree(String(licenseBytes, StandardCharsets.UTF_8))
            json.path("licenseId").asText("") == licenseId && licenseId.isNotEmpty()
        } catch (_: Throwable) {
            false
        }
    }

    private fun isLicenseServerStampValid(
        serverStamp: String,
        rootCertificatesPem: List<String>,
        nowMillis: Long,
    ): Boolean {
        return try {
            val parts = serverStamp.split(':')
            if (parts.size < 6) return false
            val base64 = Base64.getMimeDecoder()

            val expectedMachineId = parts[0]
            val timeStamp = parts[1].toLong()
            val machineId = parts[2]
            val signatureType = parts[3]
            val signatureBytes = base64.decode(parts[4].toByteArray(StandardCharsets.UTF_8))
            val certBytes = base64.decode(parts[5].toByteArray(StandardCharsets.UTF_8))
            val intermediate = ArrayList<ByteArray>()
            for (idx in 6 until parts.size) {
                intermediate += base64.decode(parts[idx].toByteArray(StandardCharsets.UTF_8))
            }

            val cert = createCertificate(
                certBytes = certBytes,
                intermediateCertsBytes = intermediate,
                rootCertificatesPem = rootCertificatesPem,
                checkValidityAtCurrentDate = true,
                nowMillis = nowMillis,
            )
            val sig = Signature.getInstance(signatureType)
            sig.initVerify(cert)
            sig.update("$timeStamp:$machineId".toByteArray(StandardCharsets.UTF_8))
            if (!sig.verify(signatureBytes)) {
                return false
            }
            expectedMachineId == machineId && abs(nowMillis - timeStamp) < TIMESTAMP_VALIDITY_PERIOD_MS
        } catch (_: Throwable) {
            false
        }
    }

    private fun createCertificate(
        certBytes: ByteArray,
        intermediateCertsBytes: Collection<ByteArray>,
        rootCertificatesPem: List<String>,
        checkValidityAtCurrentDate: Boolean,
        nowMillis: Long,
    ): X509Certificate {
        val x509Factory = CertificateFactory.getInstance("X.509")
        val cert = x509Factory.generateCertificate(ByteArrayInputStream(certBytes)) as X509Certificate

        val allCerts = HashSet<Certificate>()
        allCerts.add(cert)
        for (bytes in intermediateCertsBytes) {
            allCerts.add(x509Factory.generateCertificate(ByteArrayInputStream(bytes)))
        }

        val selector = X509CertSelector().apply { certificate = cert }
        val trustAnchors = HashSet<TrustAnchor>()
        for (rc in rootCertificatesPem) {
            val rootCert = x509Factory.generateCertificate(
                ByteArrayInputStream(rc.toByteArray(StandardCharsets.UTF_8)),
            ) as X509Certificate
            trustAnchors.add(TrustAnchor(rootCert, null))
        }

        val pkixParams = PKIXBuilderParameters(trustAnchors, selector).apply {
            isRevocationEnabled = false
            date = if (checkValidityAtCurrentDate) Date(nowMillis) else cert.notBefore
            addCertStore(CertStore.getInstance("Collection", CollectionCertStoreParameters(allCerts)))
        }

        val path = CertPathBuilder.getInstance("PKIX").build(pkixParams).certPath
        CertPathValidator.getInstance("PKIX").validate(path, pkixParams)
        return cert
    }
}
