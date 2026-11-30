package com.lakehouselens.plugin.ui

import com.intellij.openapi.project.Project
import com.intellij.openapi.ui.DialogWrapper
import com.intellij.openapi.ui.ValidationInfo
import com.intellij.ui.components.JBCheckBox
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBPasswordField
import com.intellij.ui.components.JBTextField
import com.intellij.util.ui.JBUI
import com.lakehouselens.plugin.ConnectionConfigStore
import com.lakehouselens.plugin.ConnectionKind
import com.lakehouselens.plugin.ConnectionProfile
import com.lakehouselens.plugin.LakehouseProjectService
import com.lakehouselens.plugin.LicenseFeature
import com.lakehouselens.plugin.LicenseGate
import com.lakehouselens.plugin.ProLicenseRequiredException
import com.lakehouselens.plugin.StoredS3Credentials
import java.awt.BorderLayout
import java.awt.FlowLayout
import java.awt.Font
import java.awt.GridBagConstraints
import java.awt.GridBagLayout
import java.net.URI
import javax.swing.BorderFactory
import javax.swing.DefaultComboBoxModel
import javax.swing.JButton
import javax.swing.JComboBox
import javax.swing.JComponent
import javax.swing.JPanel

/**
 * Configures and opens remote S3, Cloudflare R2, or S3-compatible (SeaweedFS / Ceph / MinIO)
 * tables directly from IntelliJ IDEA / PyCharm / DataGrip.
 *
 * Free tier allows 1 saved remote connection using ANY auth mode (Default Chain, AWS Profile/SSO,
 * Static Keys, Anonymous); 2nd+ saved remote connections unlock via Pro trial/license.
 */
class RemoteConnectionDialog(
    private val project: Project,
    private val service: LakehouseProjectService,
) : DialogWrapper(project, true) {

    private data class ProfileChoice(val profile: ConnectionProfile?) {
        override fun toString(): String =
            profile?.let { "${it.displayName.ifBlank { it.bucket }} (${it.kind} · ${it.authMode})" }
                ?: "<New Remote Connection>"
    }

    private enum class ProviderPreset(val label: String, val kind: ConnectionKind) {
        AWS_S3("AWS S3", ConnectionKind.S3),
        CLOUDFLARE_R2("Cloudflare R2", ConnectionKind.R2),
        S3_COMPATIBLE("S3-Compatible (SeaweedFS / Ceph / MinIO)", ConnectionKind.S3_COMPATIBLE),
        ;

        override fun toString(): String = label
    }

    private enum class FormatChoice(val label: String, val code: String) {
        AUTO("Auto-detect", ""),
        DELTA("Delta Lake", "DELTA"),
        ICEBERG("Apache Iceberg", "ICEBERG"),
        ;

        override fun toString(): String = label
    }

    private val profileModel = DefaultComboBoxModel<ProfileChoice>()
    private val savedProfileCombo = JComboBox(profileModel).apply {
        renderer = LakehouseUiPalette.plainTextListCellRenderer()
    }
    private val deleteProfileButton = JButton("Delete Saved")

    private val tierHintLabel = JBLabel("").apply {
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        foreground = LakehouseUiPalette.TEXT_MUTED
        LakehouseUiPalette.disableHtml(this)
    }

    private val uriField = JBTextField().apply {
        emptyText.text = "s3://my-bucket/warehouse/analytics/orders"
    }
    private val parseUriButton = JButton("Parse URI")

    private val displayNameField = JBTextField()
    private val presetCombo = JComboBox(ProviderPreset.entries.toTypedArray())
    private val bucketField = JBTextField()
    private val prefixField = JBTextField()
    private val regionField = JBTextField("us-east-1")
    private val endpointField = JBTextField()
    private val forcePathStyleCheck = JBCheckBox("Force Path-Style Addressing (recommended for SeaweedFS / Ceph / MinIO)")
    private val authModeCombo = JComboBox(arrayOf("DEFAULT_CHAIN", "PROFILE", "STATIC_KEYS", "ANONYMOUS"))
    private val awsProfileField = JBTextField().apply {
        emptyText.text = "e.g. prod-analytics-sso"
    }
    private val accessKeyField = JBTextField()
    private val secretKeyField = JBPasswordField()
    private val sessionTokenField = JBPasswordField()
    private val formatCombo = JComboBox(FormatChoice.entries.toTypedArray())

    private val testButton = JButton("Test Connection")
    private val statusLabel = JBLabel("Enter connection details, then Test Connection or Save & Inspect.").apply {
        foreground = LakehouseUiPalette.TEXT_MUTED
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        LakehouseUiPalette.disableHtml(this)
    }

    private val proMessageLabel = JBLabel("").apply {
        foreground = LakehouseUiPalette.PRO_ACCENT
        font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        LakehouseUiPalette.disableHtml(this)
    }
    val startTrialButton: JButton = JButton("Start 30-Day Pro Trial").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        isFocusable = false
        addActionListener { LicenseGate.requestLicense(project = project) }
    }
    private val proBannerPanel = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(8), JBUI.scale(4))).apply {
        background = LakehouseUiPalette.SUBTLE_BG
        border = BorderFactory.createLineBorder(LakehouseUiPalette.PRO_ACCENT, 1, true)
        add(proMessageLabel)
        add(startTrialButton)
        isVisible = false
    }

    private var editingProfileId: String = ""

    init {
        title = "Connect Remote Lakehouse Table (S3 / R2 / S3-Compatible)"
        setOKButtonText("Save && Inspect")
        init()
        reloadSavedProfiles()
        wireListeners()
        syncAuthFields()
    }

    override fun createCenterPanel(): JComponent {
        val root = JPanel(BorderLayout(0, JBUI.scale(8))).apply {
            border = JBUI.Borders.empty(6)
            preferredSize = java.awt.Dimension(JBUI.scale(680), JBUI.scale(510))
        }

        val form = JPanel(GridBagLayout())
        var row = 0

        fun addRow(labelText: String, comp: JComponent, trailing: JComponent? = null) {
            val lc = GridBagConstraints().apply {
                gridx = 0
                gridy = row
                anchor = GridBagConstraints.WEST
                insets = JBUI.insets(3, 4, 3, 8)
            }
            form.add(JBLabel(labelText), lc)

            val cc = GridBagConstraints().apply {
                gridx = 1
                gridy = row
                weightx = 1.0
                fill = GridBagConstraints.HORIZONTAL
                gridwidth = if (trailing == null) 2 else 1
                insets = JBUI.insets(3, 0, 3, 4)
            }
            form.add(comp, cc)

            if (trailing != null) {
                val tc = GridBagConstraints().apply {
                    gridx = 2
                    gridy = row
                    insets = JBUI.insets(3, 4, 3, 0)
                }
                form.add(trailing, tc)
            }
            row++
        }

        val savedRowRight = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(4), 0)).apply {
            isOpaque = false
            add(deleteProfileButton)
        }
        addRow("Saved Profile:", savedProfileCombo, savedRowRight)
        addRow("", tierHintLabel)
        addRow("Quick URI:", uriField, parseUriButton)
        addRow("Display Name:", displayNameField)
        addRow("Provider Preset:", presetCombo)
        addRow("Bucket:", bucketField)
        addRow("Table Prefix:", prefixField)
        addRow("Region:", regionField)
        addRow("Endpoint URL:", endpointField)
        addRow("", forcePathStyleCheck)
        addRow("AWS Auth Mode:", authModeCombo)
        addRow("AWS Profile Name:", awsProfileField)
        addRow("Access Key ID:", accessKeyField)
        addRow("Secret Access Key:", secretKeyField)
        addRow("Session Token (Opt):", sessionTokenField)
        addRow("Format:", formatCombo)

        val bottomPanel = JPanel(BorderLayout(0, JBUI.scale(6))).apply {
            val testRow = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(8), 0)).apply {
                isOpaque = false
                add(testButton)
                add(statusLabel)
            }
            add(testRow, BorderLayout.NORTH)
            add(proBannerPanel, BorderLayout.SOUTH)
        }

        root.add(form, BorderLayout.CENTER)
        root.add(bottomPanel, BorderLayout.SOUTH)
        return root
    }

    private var testJob: kotlinx.coroutines.Job? = null

    override fun dispose() {
        testJob?.cancel()
        super.dispose()
    }

    override fun doValidate(): ValidationInfo? {
        val bucket = bucketField.text.trim()
        if (bucket.isEmpty()) {
            return ValidationInfo("Bucket name is required.", bucketField)
        }
        val preset = presetCombo.selectedItem as? ProviderPreset ?: ProviderPreset.AWS_S3
        val endpoint = endpointField.text.trim()
        if (preset != ProviderPreset.AWS_S3 && endpoint.isEmpty()) {
            return ValidationInfo("Endpoint URL is required for ${preset.label}.", endpointField)
        }
        val authMode = authModeCombo.selectedItem as? String ?: "DEFAULT_CHAIN"
        if (authMode == "PROFILE" && awsProfileField.text.trim().isEmpty()) {
            return ValidationInfo("AWS Profile Name is required when Auth Mode is PROFILE.", awsProfileField)
        }
        if (authMode == "STATIC_KEYS") {
            if (accessKeyField.text.trim().isEmpty()) {
                return ValidationInfo("Access Key ID is required for STATIC_KEYS auth mode.", accessKeyField)
            }
            if (secretKeyField.password.isEmpty() && editingProfileId.isBlank()) {
                return ValidationInfo("Secret Access Key is required for new STATIC_KEYS connections.", secretKeyField)
            }
        }
        return null
    }

    override fun doOKAction() {
        val validation = doValidate()
        if (validation != null) {
            setErrorText(validation.message, validation.component)
            return
        }
        setErrorText(null)
        proBannerPanel.isVisible = false
        isOKActionEnabled = false
        statusLabel.text = "Saving remote profile..."
        statusLabel.foreground = LakehouseUiPalette.TEXT_MUTED

        val profile = buildProfile()
        val creds = buildTransientCredentials()
        service.saveRemoteProfileAsync(profile, creds) { result ->
            result.onSuccess { saved ->
                editingProfileId = saved.id
                service.inspectConnectionProfile(saved, creds)
                close(OK_EXIT_CODE)
            }.onFailure { err ->
                isOKActionEnabled = true
                if (err is ProLicenseRequiredException) {
                    proMessageLabel.text = err.message ?: "Pro license required for multiple saved remote connections."
                    proBannerPanel.isVisible = true
                    statusLabel.text = "Free tier limit reached (1 saved remote connection). Update existing profile or start 30-day Pro trial."
                    statusLabel.foreground = LakehouseUiPalette.PRO_ACCENT
                } else {
                    statusLabel.text = err.message ?: "Failed to save connection profile."
                    statusLabel.foreground = LakehouseUiPalette.colorForHealth(20)
                }
            }
        }
    }

    private fun wireListeners() {
        savedProfileCombo.addActionListener {
            val chosen = (savedProfileCombo.selectedItem as? ProfileChoice)?.profile
            if (chosen != null) {
                populateFromProfile(chosen)
            } else {
                editingProfileId = ""
                displayNameField.text = ""
                bucketField.text = ""
                prefixField.text = ""
                endpointField.text = ""
                awsProfileField.text = ""
                accessKeyField.text = ""
                secretKeyField.text = ""
                sessionTokenField.text = ""
            }
            deleteProfileButton.isEnabled = chosen != null
            proBannerPanel.isVisible = false
        }

        deleteProfileButton.addActionListener {
            val chosen = (savedProfileCombo.selectedItem as? ProfileChoice)?.profile ?: return@addActionListener
            deleteProfileButton.isEnabled = false
            service.removeSavedProfileAsync(chosen) {
                editingProfileId = ""
                reloadSavedProfiles()
                statusLabel.text = "Removed saved connection '${chosen.displayName}'."
            }
        }

        parseUriButton.addActionListener {
            val parsed = parseS3Uri(uriField.text)
            if (parsed == null) {
                statusLabel.text = "Could not parse URI; expected e.g. s3://bucket/prefix/to/table"
                statusLabel.foreground = LakehouseUiPalette.colorForHealth(40)
            } else {
                bucketField.text = parsed.first
                prefixField.text = parsed.second
                if (displayNameField.text.isBlank()) {
                    displayNameField.text = if (parsed.second.isNotBlank()) {
                        "${parsed.first}/${parsed.second.substringAfterLast('/')}"
                    } else {
                        parsed.first
                    }
                }
                statusLabel.text = "Parsed bucket '${parsed.first}' and prefix '${parsed.second}'."
                statusLabel.foreground = LakehouseUiPalette.TEXT_MUTED
            }
        }

        presetCombo.addActionListener {
            when (presetCombo.selectedItem as? ProviderPreset) {
                ProviderPreset.AWS_S3 -> {
                    forcePathStyleCheck.isSelected = false
                    if (regionField.text.trim() == "auto" || regionField.text.isBlank()) {
                        regionField.text = "us-east-1"
                    }
                }
                ProviderPreset.CLOUDFLARE_R2 -> {
                    forcePathStyleCheck.isSelected = false
                    regionField.text = "auto"
                    authModeCombo.selectedItem = "STATIC_KEYS"
                }
                ProviderPreset.S3_COMPATIBLE -> {
                    forcePathStyleCheck.isSelected = true
                    if (regionField.text.isBlank() || regionField.text.trim() == "auto") {
                        regionField.text = "us-east-1"
                    }
                    authModeCombo.selectedItem = "STATIC_KEYS"
                }
                null -> Unit
            }
            syncAuthFields()
        }

        authModeCombo.addActionListener { syncAuthFields() }

        testButton.addActionListener {
            val validation = doValidate()
            if (validation != null) {
                setErrorText(validation.message, validation.component)
                return@addActionListener
            }
            val authMode = authModeCombo.selectedItem as? String ?: "DEFAULT_CHAIN"
            val creds = buildTransientCredentials()
            if (authMode == "STATIC_KEYS" && creds == null && editingProfileId.isNotBlank()) {
                statusLabel.text = "Enter Secret Access Key to re-test, or click Save & Inspect to reuse PasswordSafe credentials."
                statusLabel.foreground = LakehouseUiPalette.TEXT_MUTED
                return@addActionListener
            }
            testButton.isEnabled = false
            statusLabel.text = "Probing remote endpoint..."
            statusLabel.foreground = LakehouseUiPalette.TEXT_MUTED
            val cfg = try {
                LakehouseProjectService.toS3Config(buildProfile(), creds)
            } catch (e: IllegalArgumentException) {
                testButton.isEnabled = true
                statusLabel.text = e.message ?: "Invalid connection settings."
                statusLabel.foreground = LakehouseUiPalette.colorForHealth(20)
                return@addActionListener
            }
            testJob?.cancel()
            testJob = service.testS3ConnectionAsync(cfg) { res ->
                if (isDisposed) return@testS3ConnectionAsync
                testButton.isEnabled = true
                res.onSuccess { msg ->
                    statusLabel.text = msg
                    statusLabel.foreground = LakehouseUiPalette.colorForHealth(95)
                }.onFailure { err ->
                    statusLabel.text = "Connection failed: ${err.message ?: err::class.java.simpleName}"
                    statusLabel.foreground = LakehouseUiPalette.colorForHealth(20)
                }
            }
        }
    }

    private fun reloadSavedProfiles() {
        val store = ConnectionConfigStore.getInstance()
        val remotes = store.remoteProfiles()
        val status = LicenseGate.currentStatus()
        val hasUnlimited = LicenseGate.isFeatureAllowed(LicenseFeature.UNLIMITED_REMOTE_CONNECTIONS, status)
        tierHintLabel.text = when {
            status.isFreeEdition ->
                "Saved remote connections: ${remotes.size} (AWS S3, Cloudflare R2, SeaweedFS, Ceph, MinIO)."
            hasUnlimited ->
                "Pro active: Unlimited saved remote connections (${remotes.size} saved)."
            else ->
                "Free tier: ${remotes.size}/${ConnectionConfigStore.FREE_MAX_REMOTE_CONNECTIONS} saved remote connection used (all AWS auth modes, R2, SeaweedFS, Ceph, MinIO included)."
        }

        profileModel.removeAllElements()
        profileModel.addElement(ProfileChoice(null))
        remotes.forEach { profileModel.addElement(ProfileChoice(it)) }
        if (remotes.isNotEmpty()) {
            savedProfileCombo.selectedIndex = 1
            populateFromProfile(remotes.first())
            deleteProfileButton.isEnabled = true
        } else {
            savedProfileCombo.selectedIndex = 0
            deleteProfileButton.isEnabled = false
        }
    }

    private fun populateFromProfile(profile: ConnectionProfile) {
        editingProfileId = profile.id
        displayNameField.text = profile.displayName
        presetCombo.selectedItem = when (profile.kind) {
            ConnectionKind.R2 -> ProviderPreset.CLOUDFLARE_R2
            ConnectionKind.MINIO, ConnectionKind.S3_COMPATIBLE -> ProviderPreset.S3_COMPATIBLE
            else -> ProviderPreset.AWS_S3
        }
        bucketField.text = profile.bucket
        prefixField.text = profile.prefix
        regionField.text = profile.region.ifBlank { "us-east-1" }
        endpointField.text = profile.endpoint
        forcePathStyleCheck.isSelected = profile.forcePathStyle
        authModeCombo.selectedItem = profile.authMode.ifBlank { "DEFAULT_CHAIN" }
        awsProfileField.text = profile.awsProfileName
        accessKeyField.text = profile.accessKeyId
        secretKeyField.text = ""
        sessionTokenField.text = ""
        formatCombo.selectedItem = FormatChoice.entries.firstOrNull { it.code == profile.preferredFormat } ?: FormatChoice.AUTO
        syncAuthFields()
    }

    private fun syncAuthFields() {
        val mode = authModeCombo.selectedItem as? String ?: "DEFAULT_CHAIN"
        awsProfileField.isEnabled = mode == "PROFILE"
        val isStatic = mode == "STATIC_KEYS"
        accessKeyField.isEnabled = isStatic
        secretKeyField.isEnabled = isStatic
        sessionTokenField.isEnabled = isStatic
    }

    private fun buildProfile(): ConnectionProfile {
        val preset = presetCombo.selectedItem as? ProviderPreset ?: ProviderPreset.AWS_S3
        val formatChoice = formatCombo.selectedItem as? FormatChoice ?: FormatChoice.AUTO
        val bucket = bucketField.text.trim()
        return ConnectionProfile(
            id = editingProfileId,
            displayName = displayNameField.text.trim().ifBlank { bucket },
            kind = preset.kind,
            localPath = "",
            bucket = bucket,
            prefix = prefixField.text.trim().trim('/'),
            region = regionField.text.trim().ifBlank { "us-east-1" },
            endpoint = endpointField.text.trim(),
            forcePathStyle = forcePathStyleCheck.isSelected,
            authMode = (authModeCombo.selectedItem as? String) ?: "DEFAULT_CHAIN",
            awsProfileName = awsProfileField.text.trim(),
            accessKeyId = accessKeyField.text.trim(),
            preferredFormat = formatChoice.code,
        )
    }

    private fun buildTransientCredentials(): StoredS3Credentials? {
        val authMode = authModeCombo.selectedItem as? String ?: "DEFAULT_CHAIN"
        if (authMode != "STATIC_KEYS") return null
        val access = accessKeyField.text.trim()
        val secret = String(secretKeyField.password)
        val token = String(sessionTokenField.password).trim().ifBlank { null }
        if (access.isBlank() || secret.isEmpty()) return null
        return StoredS3Credentials(accessKeyId = access, secretAccessKey = secret, sessionToken = token)
    }

    companion object {
        /** Parses `s3://bucket/prefix`, `s3a://bucket/prefix`, or `r2://bucket/prefix` into `(bucket, prefix)`. */
        fun parseS3Uri(rawUri: String): Pair<String, String>? {
            val trimmed = rawUri.trim()
            if (trimmed.isEmpty()) return null
            val parsed = runCatching { URI.create(trimmed) }.getOrNull() ?: return null
            val scheme = parsed.scheme?.lowercase() ?: return null
            if (scheme !in setOf("s3", "s3a", "s3n", "r2")) return null
            val bucket = parsed.host?.trim().orEmpty()
            if (bucket.isEmpty()) return null
            val prefix = parsed.path?.trim('/') ?: ""
            return bucket to prefix
        }
    }
}
