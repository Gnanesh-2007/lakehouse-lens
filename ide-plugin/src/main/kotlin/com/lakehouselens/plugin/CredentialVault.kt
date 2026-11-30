package com.lakehouselens.plugin

import com.intellij.credentialStore.CredentialAttributes
import com.intellij.credentialStore.Credentials
import com.intellij.credentialStore.generateServiceName
import com.intellij.ide.passwordSafe.PasswordSafe
import com.intellij.openapi.application.ApplicationManager
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

data class StoredS3Credentials(
    val accessKeyId: String,
    val secretAccessKey: String,
    val sessionToken: String? = null,
) {
    override fun toString(): String =
        "StoredS3Credentials(accessKeyId=$accessKeyId, secretAccessKey=***, hasSessionToken=${!sessionToken.isNullOrEmpty()})"
}

/**
 * Stores and retrieves S3/R2/MinIO secret keys exclusively in IntelliJ's OS-backed [PasswordSafe].
 * Strictly forbids EDT calls to avoid UI stalls on macOS Keychain / GNOME Keyring / Windows DPAPI.
 */
object CredentialVault {

    private const val SUBSYSTEM = "LakehouseLens"

    private fun secretAttributes(profileId: String, accessKeyId: String): CredentialAttributes =
        CredentialAttributes(generateServiceName(SUBSYSTEM, "$profileId:secret"), accessKeyId)

    private fun sessionTokenAttributes(profileId: String, accessKeyId: String): CredentialAttributes =
        CredentialAttributes(generateServiceName(SUBSYSTEM, "$profileId:sessionToken"), accessKeyId)

    fun saveBlocking(profileId: String, creds: StoredS3Credentials) {
        assertOffEdt("CredentialVault.saveBlocking")
        val safe = PasswordSafe.instance
        safe.set(
            secretAttributes(profileId, creds.accessKeyId),
            Credentials(creds.accessKeyId, creds.secretAccessKey),
        )
        val tokenAttrs = sessionTokenAttributes(profileId, creds.accessKeyId)
        val token = creds.sessionToken?.takeIf { it.isNotBlank() }
        if (token != null) {
            safe.set(tokenAttrs, Credentials(creds.accessKeyId, token))
        } else {
            safe.set(tokenAttrs, null)
        }
    }

    fun loadBlocking(profileId: String, accessKeyId: String): StoredS3Credentials? {
        assertOffEdt("CredentialVault.loadBlocking")
        val safe = PasswordSafe.instance
        val secretCreds = safe.get(secretAttributes(profileId, accessKeyId)) ?: return null
        val secret = secretCreds.getPasswordAsString() ?: return null
        val token = safe.get(sessionTokenAttributes(profileId, accessKeyId))?.getPasswordAsString()
        return StoredS3Credentials(
            accessKeyId = secretCreds.userName ?: accessKeyId,
            secretAccessKey = secret,
            sessionToken = token,
        )
    }

    fun clearBlocking(profileId: String, accessKeyId: String) {
        assertOffEdt("CredentialVault.clearBlocking")
        val safe = PasswordSafe.instance
        safe.set(secretAttributes(profileId, accessKeyId), null)
        safe.set(sessionTokenAttributes(profileId, accessKeyId), null)
    }

    suspend fun save(profileId: String, creds: StoredS3Credentials) = withContext(Dispatchers.IO) {
        saveBlocking(profileId, creds)
    }

    suspend fun load(profileId: String, accessKeyId: String): StoredS3Credentials? = withContext(Dispatchers.IO) {
        loadBlocking(profileId, accessKeyId)
    }

    suspend fun clear(profileId: String, accessKeyId: String) = withContext(Dispatchers.IO) {
        clearBlocking(profileId, accessKeyId)
    }

    private fun assertOffEdt(caller: String) {
        val app = ApplicationManager.getApplication()
        check(app == null || !app.isDispatchThread) {
            "$caller must not be invoked on the Event Dispatch Thread (EDT)."
        }
    }
}
