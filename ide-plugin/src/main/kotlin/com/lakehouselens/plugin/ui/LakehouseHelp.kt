package com.lakehouselens.plugin.ui

/**
 * Single source of truth for the in-product "how to use" text, shared by the welcome screen,
 * the toolbar "?" dialog and the tab tooltips so they cannot drift apart.
 */
internal object LakehouseHelp {

    const val REVIEWS_URL = "https://plugins.jetbrains.com/plugin/36609-lakehouse-lens/reviews"
    const val ISSUES_URL = "https://github.com/Gnanesh-2007/lakehouse-lens/issues"

    const val TITLE ="Inspect Apache Iceberg & Delta Lake tables — no cluster needed"
    const val TAGLINE = "See which partitions are full of tiny files, what a compaction would touch, and what changed between versions."

    val GET_STARTED: List<String> = listOf(
        "1.  Click \"Load Demo Lakehouse\" to explore a sample table with 10 versions.",
        "2.  Or click \"Open Local Table...\" and choose a table folder (it holds _delta_log for Delta, or metadata for Iceberg).",
        "3.  Or click \"Connect Remote...\" for S3, R2, MinIO and other S3-compatible storage.",
    )

    val HEATMAP_GUIDE: List<String> = listOf(
        "Each tile is one data file, and each row is a partition. A wall of red tiles means small-file bloat.",
        "Colour shows file size: red < 1 MB, orange 1-16 MB, teal 16-64 MB, green 64-256 MB, blue > 256 MB.",
        "Hatched tiles carry deletion vectors or delete files. Drag the slider or press Play to move through versions.",
    )

    /** One entry per tab, in tab order: name to tooltip. */
    val TABS: List<Pair<String, String>> = listOf(
        "Time-Scrub Heatmap" to "File layout: one tile per data file, coloured by size. Use the slider to move through table versions.",
        "Overview & Findings" to "Table summary, health findings, and a per-partition breakdown.",
        "Data-Skipping Simulator" to "Type a SQL WHERE clause to see which files would be scanned vs. skipped, without running a query.",
        "Lineage & Diff" to "Version history, schema, and a diff of files, bytes and columns between any two versions.",
        "Maintenance SQL" to "Copy-ready OPTIMIZE / VACUUM / rewrite_data_files SQL for the partitions that need it. Nothing is run for you.",
    )

    /** Plain-text version for the "?" dialog. */
    fun plainText(): String = buildString {
        appendLine(TITLE)
        appendLine(TAGLINE)
        appendLine()
        appendLine("Get started")
        GET_STARTED.forEach { appendLine(it) }
        appendLine()
        appendLine("Reading the heatmap")
        HEATMAP_GUIDE.forEach { appendLine(it) }
        appendLine()
        appendLine("What each tab is for")
        TABS.forEach { (name, tip) -> appendLine("•  $name: $tip") }
        appendLine()
        appendLine("Feedback")
        appendLine("Found a bug or have an idea? Report it at $ISSUES_URL")
        appendLine("If Lakehouse Lens helped, a short review at $REVIEWS_URL means a lot.")
    }.trimEnd()
}
