package com.lakehouselens.plugin.ui

import com.intellij.openapi.Disposable
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBPanel
import com.intellij.util.ui.JBUI
import com.lakehouselens.model.SnapshotNode
import java.awt.BorderLayout
import java.awt.FlowLayout
import java.awt.Font
import javax.swing.BorderFactory
import javax.swing.JButton
import javax.swing.JPanel
import javax.swing.JSlider
import javax.swing.Timer

/**
 * Full-history Time-Scrub slider + transport controls (`First`, `Prev`, `Play/Pause`, `Next`, `Latest`).
 * Completely unlocked on Free & Pro tiers (zero artificial snapshot count cap).
 */
class TimeScrubControlsBar(
    private val onScrubRequested: (Long) -> Unit,
) : JBPanel<TimeScrubControlsBar>(BorderLayout()), Disposable {

    private var snapshots: List<SnapshotNode> = emptyList()
    private var currentIndex: Int = -1
    private var suppressSliderEvents: Boolean = false
    private var pendingTargetSnapshotId: Long? = null

    private val firstButton = navButton("|<", "First snapshot") { moveToIndex(0) }
    private val prevButton = navButton("<", "Previous snapshot") { moveToIndex(currentIndex - 1) }
    private val playButton = JButton("Play").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        isFocusable = false
        addActionListener { togglePlayback() }
    }
    private val nextButton = navButton(">", "Next snapshot") { moveToIndex(currentIndex + 1) }
    private val latestButton = navButton(">|", "Latest snapshot") { moveToIndex(snapshots.lastIndex) }

    val slider: JSlider = JSlider(0, 0, 0).apply {
        isOpaque = false
        paintTicks = true
        snapToTicks = true
        majorTickSpacing = 1
        isEnabled = false
        addChangeListener {
            if (suppressSliderEvents || snapshots.isEmpty()) return@addChangeListener
            val idx = value.coerceIn(0, snapshots.lastIndex)
            if (idx == currentIndex) return@addChangeListener
            val targetId = snapshots[idx].id
            pendingTargetSnapshotId = targetId
            previewStatus(idx, isScrubbing = true)
            if (valueIsAdjusting) {
                debounceTimer.restart()
            } else {
                debounceTimer.stop()
                currentIndex = idx
                onScrubRequested(targetId)
            }
        }
    }

    private val statusLabel = JBLabel("No snapshot timeline loaded").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        foreground = LakehouseUiPalette.TEXT_PRIMARY
        LakehouseUiPalette.disableHtml(this)
    }

    private val debounceTimer = Timer(75) {
        val targetId = pendingTargetSnapshotId ?: return@Timer
        val idx = snapshots.indexOfFirst { it.id == targetId }
        if (idx >= 0) {
            currentIndex = idx
        }
        onScrubRequested(targetId)
    }.apply { isRepeats = false }

    private val playTimer = Timer(750) {
        if (snapshots.isEmpty() || currentIndex >= snapshots.lastIndex) {
            stopPlayback()
            return@Timer
        }
        moveToIndex(currentIndex + 1)
    }

    init {
        background = LakehouseUiPalette.CARD_BG
        border = BorderFactory.createCompoundBorder(
            BorderFactory.createMatteBorder(1, 0, 0, 0, LakehouseUiPalette.CARD_BORDER),
            JBUI.Borders.empty(6, 8),
        )

        val transport = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(4), 0)).apply {
            isOpaque = false
            add(firstButton)
            add(prevButton)
            add(playButton)
            add(nextButton)
            add(latestButton)
        }

        val rightStatus = JPanel(FlowLayout(FlowLayout.RIGHT, JBUI.scale(4), 4)).apply {
            isOpaque = false
            add(statusLabel)
        }

        add(transport, BorderLayout.WEST)
        add(slider, BorderLayout.CENTER)
        add(rightStatus, BorderLayout.EAST)
    }

    fun updateTimeline(
        timeline: List<SnapshotNode>,
        activeSnapshotId: Long,
        activeFiles: Long,
        activeBytes: Long,
        healthScore: Int,
        isScrubbing: Boolean,
    ) {
        val ordered = timeline
        snapshots = ordered
        val idx = ordered.indexOfFirst { it.id == activeSnapshotId }.let {
            if (it >= 0) it else ordered.lastIndex
        }
        currentIndex = idx

        suppressSliderEvents = true
        try {
            slider.minimum = 0
            slider.maximum = (ordered.size - 1).coerceAtLeast(0)
            slider.value = idx.coerceAtLeast(0)
            slider.majorTickSpacing = when {
                ordered.size <= 15 -> 1
                ordered.size <= 50 -> 5
                else -> (ordered.size / 10).coerceAtLeast(1)
            }
            slider.isEnabled = ordered.size > 1
        } finally {
            suppressSliderEvents = false
        }

        updateButtonsEnabled()
        if (idx >= 0 && idx < ordered.size) {
            val node = ordered[idx]
            val scrubTag = if (isScrubbing) " · loading..." else ""
            statusLabel.text =
                "v${node.id} ${node.operation} (snapshot ${idx + 1} of ${ordered.size}) · " +
                "$activeFiles files · ${LakehouseUiPalette.formatBytes(activeBytes)} · Health $healthScore/100$scrubTag"
        } else {
            statusLabel.text = "$activeFiles files · ${LakehouseUiPalette.formatBytes(activeBytes)} · Health $healthScore/100"
        }
    }

    internal fun statusText(): String = statusLabel.text

    fun stopPlayback() {
        if (playTimer.isRunning) {
            playTimer.stop()
        }
        playButton.text = "Play"
    }

    private fun togglePlayback() {
        if (snapshots.size <= 1) return
        if (playTimer.isRunning) {
            stopPlayback()
        } else {
            if (currentIndex >= snapshots.lastIndex) {
                moveToIndex(0)
            }
            playButton.text = "Pause"
            playTimer.start()
        }
    }

    private fun moveToIndex(targetIdx: Int) {
        if (snapshots.isEmpty()) return
        val clamped = targetIdx.coerceIn(0, snapshots.lastIndex)
        if (clamped == currentIndex) return
        currentIndex = clamped
        suppressSliderEvents = true
        try {
            slider.value = clamped
        } finally {
            suppressSliderEvents = false
        }
        updateButtonsEnabled()
        onScrubRequested(snapshots[clamped].id)
    }

    private fun previewStatus(idx: Int, isScrubbing: Boolean) {
        val node = snapshots.getOrNull(idx) ?: return
        val tag = if (isScrubbing) " · scrubbing..." else ""
        statusLabel.text = "v${node.id} ${node.operation} (snapshot ${idx + 1} of ${snapshots.size})$tag"
    }

    private fun updateButtonsEnabled() {
        val multi = snapshots.size > 1
        firstButton.isEnabled = multi && currentIndex > 0
        prevButton.isEnabled = multi && currentIndex > 0
        playButton.isEnabled = multi
        nextButton.isEnabled = multi && currentIndex < snapshots.lastIndex
        latestButton.isEnabled = multi && currentIndex < snapshots.lastIndex
    }

    private fun navButton(text: String, tooltip: String, action: () -> Unit): JButton =
        JButton(text).apply {
            toolTipText = tooltip
            font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
            isFocusable = false
            margin = JBUI.insets(2, 6)
            addActionListener {
                stopPlayback()
                action()
            }
        }

    override fun dispose() {
        debounceTimer.stop()
        playTimer.stop()
    }
}
