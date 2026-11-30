package com.lakehouselens.plugin

import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.components.PersistentStateComponent
import com.intellij.openapi.components.Service
import com.intellij.openapi.components.State
import com.intellij.openapi.components.Storage

enum class ConnectionKind {
    LOCAL,
    S3,
    R2,
    MINIO,
    S3_COMPATIBLE,
}

data class ConnectionProfile(
    var id: String = "",
    var displayName: String = "",
    var kind: ConnectionKind = ConnectionKind.LOCAL,
    var localPath: String = "",
    var bucket: String = "",
    var prefix: String = "",
    var region: String = "us-east-1",
    var endpoint: String = "",
    var forcePathStyle: Boolean = false,
    var authMode: String = "DEFAULT_CHAIN",
    var awsProfileName: String = "",
    var accessKeyId: String = "",
    var preferredFormat: String = "",
    var lastOpenedEpochMs: Long = 0L,
)

/**
 * Application-level non-secret connection configuration persistence.
 * Secret keys and session tokens are strictly excluded and live in [CredentialVault].
 */
@Service(Service.Level.APP)
@State(
    name = "LakehouseLensConnections",
    storages = [Storage("lakehouse-lens-connections.xml")],
)
class ConnectionConfigStore : PersistentStateComponent<ConnectionConfigStore.State> {

    data class State(
        var profiles: MutableList<ConnectionProfile> = mutableListOf(),
    )

    private var state = State()

    // All access to [state] is serialized on this instance: profiles are saved from Dispatchers.IO,
    // read from the EDT, and snapshotted by the platform's persistence thread.
    @Synchronized
    override fun getState(): State = State(profiles = state.profiles.mapTo(mutableListOf()) { it.copy() })

    @Synchronized
    override fun loadState(state: State) {
        this.state = state
    }

    @Synchronized
    fun listProfiles(): List<ConnectionProfile> =
        state.profiles.sortedByDescending { it.lastOpenedEpochMs }.map { it.copy() }

    fun remoteProfiles(): List<ConnectionProfile> =
        listProfiles().filter { it.kind != ConnectionKind.LOCAL }

    @Synchronized
    fun upsertProfile(profile: ConnectionProfile) {
        val idx = state.profiles.indexOfFirst { it.id == profile.id && profile.id.isNotBlank() }
        if (idx >= 0) {
            state.profiles[idx] = profile
        } else {
            state.profiles.add(profile)
        }
    }

    /**
     * Enforces Free-tier limit of [FREE_MAX_REMOTE_CONNECTIONS] saved remote connection (any auth
     * type: Default Chain, AWS Profile/SSO/AssumeRole, Static Keys, MinIO, R2) while leaving
     * local connections and Pro-licensed users unrestricted.
     */
    @Synchronized
    fun upsertProfileGuarded(
        profile: ConnectionProfile,
        status: LicenseStatus = LicenseGate.currentStatus(),
    ) {
        assertCanSave(profile, status)
        upsertProfile(profile)
    }

    /** Throws [ProLicenseRequiredException] when saving [profile] would exceed the Free remote-connection limit. */
    @Synchronized
    fun assertCanSave(
        profile: ConnectionProfile,
        status: LicenseStatus = LicenseGate.currentStatus(),
    ) {
        if (profile.kind != ConnectionKind.LOCAL &&
            !LicenseGate.isFeatureAllowed(LicenseFeature.UNLIMITED_REMOTE_CONNECTIONS, status)
        ) {
            val existingRemoteIds = state.profiles
                .filter { it.kind != ConnectionKind.LOCAL && it.id.isNotBlank() }
                .mapTo(HashSet()) { it.id }
            val isUpdatingExistingRemote = profile.id.isNotBlank() && profile.id in existingRemoteIds
            val totalDistinctRemotes = state.profiles.count { it.kind != ConnectionKind.LOCAL }
            if (!isUpdatingExistingRemote && totalDistinctRemotes >= FREE_MAX_REMOTE_CONNECTIONS) {
                throw ProLicenseRequiredException(
                    LicenseFeature.UNLIMITED_REMOTE_CONNECTIONS,
                    "Free tier allows $FREE_MAX_REMOTE_CONNECTIONS saved remote connection (any AWS auth mode, R2, or S3-Compatible store like SeaweedFS/Ceph/MinIO). " +
                        "Upgrade to Lakehouse Lens Pro for unlimited saved remote connections and catalogs.",
                )
            }
        }
    }

    @Synchronized
    fun removeProfile(id: String) {
        state.profiles.removeIf { it.id == id }
    }

    companion object {
        const val FREE_MAX_REMOTE_CONNECTIONS: Int = 1

        fun getInstance(): ConnectionConfigStore =
            ApplicationManager.getApplication().getService(ConnectionConfigStore::class.java)
    }
}
