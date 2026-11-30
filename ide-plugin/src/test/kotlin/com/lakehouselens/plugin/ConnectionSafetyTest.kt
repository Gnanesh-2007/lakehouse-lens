package com.lakehouselens.plugin

import com.lakehouselens.storage.S3AuthMode
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class ConnectionSafetyTest {

    private val free = LicenseStatus(isProActive = false, licensedTo = null, isEvaluation = false, detail = "test")

    private fun remote(id: String, mode: String = "STATIC_KEYS") = ConnectionProfile(
        id = id,
        displayName = id,
        kind = ConnectionKind.S3,
        bucket = "b-$id",
        authMode = mode,
    )

    @Test
    fun `unknown auth mode is rejected instead of falling back to the default credential chain`() {
        val ex = assertThrows(IllegalArgumentException::class.java) {
            LakehouseProjectService.toS3Config(remote("a", mode = "STATIC_KEY_TYPO"))
        }
        assertTrue(ex.message!!.contains("STATIC_KEY_TYPO"), ex.message)
    }

    @Test
    fun `blank and known auth modes parse`() {
        assertEquals(S3AuthMode.DEFAULT_CHAIN, LakehouseProjectService.parseAuthMode(""))
        assertEquals(S3AuthMode.DEFAULT_CHAIN, LakehouseProjectService.parseAuthMode("  "))
        assertEquals(S3AuthMode.STATIC_KEYS, LakehouseProjectService.parseAuthMode("static_keys"))
        S3AuthMode.entries.forEach { assertEquals(it, LakehouseProjectService.parseAuthMode(it.name)) }
    }

    @Test
    fun `assertCanSave blocks a second free remote without persisting anything`() {
        val store = ConnectionConfigStore()
        store.upsertProfileGuarded(remote("one"), free)
        assertThrows(ProLicenseRequiredException::class.java) { store.assertCanSave(remote("two"), free) }
        assertThrows(ProLicenseRequiredException::class.java) { store.upsertProfileGuarded(remote("two"), free) }
        assertEquals(listOf("one"), store.listProfiles().map { it.id })
        // Editing the existing one is still allowed.
        store.assertCanSave(remote("one").copy(displayName = "renamed"), free)
    }

    @Test
    fun `concurrent free saves never exceed the remote limit`() {
        repeat(50) {
            val store = ConnectionConfigStore()
            val pool = Executors.newFixedThreadPool(8)
            try {
                val futures = (1..8).map { i ->
                    pool.submit<Boolean> {
                        runCatching { store.upsertProfileGuarded(remote("p$i"), free) }.isSuccess
                    }
                }
                val successes = futures.count { it.get(10, TimeUnit.SECONDS) }
                assertEquals(1, successes)
                assertEquals(1, store.remoteProfiles().size)
            } finally {
                pool.shutdownNow()
            }
        }
    }

    @Test
    fun `listProfiles and getState return snapshots, not live mutable state`() {
        val store = ConnectionConfigStore()
        store.upsertProfileGuarded(remote("one"), free)
        store.listProfiles().first().displayName = "mutated"
        store.state.profiles.clear()
        assertEquals("one", store.listProfiles().single().displayName)
    }

    @Test
    fun `rotating or dropping static keys orphans exactly the old vault entry`() {
        val before = remote("a").copy(accessKeyId = "AKIAOLD")
        // same key, same mode: nothing orphaned
        assertEquals(null, LakehouseProjectService.staleVaultAccessKey(before, before.copy(displayName = "x")))
        // rotated key
        assertEquals("AKIAOLD", LakehouseProjectService.staleVaultAccessKey(before, before.copy(accessKeyId = "AKIANEW")))
        // switched away from static keys
        assertEquals("AKIAOLD", LakehouseProjectService.staleVaultAccessKey(before, before.copy(authMode = "PROFILE")))
        // brand-new profile, or previous profile never used static keys
        assertEquals(null, LakehouseProjectService.staleVaultAccessKey(null, before))
        assertEquals(null, LakehouseProjectService.staleVaultAccessKey(before.copy(authMode = "PROFILE"), before))
        assertEquals(null, LakehouseProjectService.staleVaultAccessKey(before.copy(accessKeyId = " "), before))
    }
}
