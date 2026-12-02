package com.lakehouselens.plugin.ui

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class LakehouseHelpTest {

    @Test
    fun `help text names the real toolbar buttons and every tab`() {
        val text = LakehouseHelp.plainText()
        for (button in listOf("Load Demo Lakehouse", "Open Local Table", "Connect Remote")) {
            assertTrue(text.contains(button), "Help should mention the \"$button\" button")
        }
        for ((tab, _) in LakehouseHelp.TABS) {
            assertTrue(text.contains(tab), "Help should describe the \"$tab\" tab")
        }
    }

    @Test
    fun `help text includes the issue tracker and review links`() {
        val text = LakehouseHelp.plainText()
        assertTrue(text.contains(LakehouseHelp.ISSUES_URL))
        assertTrue(text.contains(LakehouseHelp.REVIEWS_URL))
        assertTrue(LakehouseHelp.ISSUES_URL.startsWith("https://github.com/"))
        assertTrue(LakehouseHelp.REVIEWS_URL.startsWith("https://plugins.jetbrains.com/plugin/"))
    }

    @Test
    fun `there is one tooltip per tab and the colour legend covers all five size buckets`() {
        assertEquals(5, LakehouseHelp.TABS.size)
        val legend = LakehouseHelp.HEATMAP_GUIDE.joinToString(" ")
        for (colour in listOf("red", "orange", "teal", "green", "blue")) {
            assertTrue(legend.contains(colour), "Legend should mention $colour")
        }
    }
}
