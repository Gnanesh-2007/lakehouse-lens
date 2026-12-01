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
    fun `there is one tooltip per tab and the colour legend covers all five size buckets`() {
        assertEquals(5, LakehouseHelp.TABS.size)
        val legend = LakehouseHelp.HEATMAP_GUIDE.joinToString(" ")
        for (colour in listOf("red", "orange", "teal", "green", "blue")) {
            assertTrue(legend.contains(colour), "Legend should mention $colour")
        }
    }
}
