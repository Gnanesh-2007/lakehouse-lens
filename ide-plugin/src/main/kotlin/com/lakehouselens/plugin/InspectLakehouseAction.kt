package com.lakehouselens.plugin

import com.intellij.openapi.actionSystem.ActionUpdateThread
import com.intellij.openapi.actionSystem.AnAction
import com.intellij.openapi.actionSystem.AnActionEvent
import com.intellij.openapi.actionSystem.CommonDataKeys
import com.intellij.openapi.project.DumbAware
import com.intellij.openapi.wm.ToolWindowManager
import java.nio.file.Path

/**
 * Context-menu action enabled strictly for directories containing `_delta_log/` or `metadata/`.
 * Runs [update] strictly on [ActionUpdateThread.BGT] with lightweight VFS child checks only.
 */
class InspectLakehouseAction : AnAction(), DumbAware {

    override fun getActionUpdateThread(): ActionUpdateThread = ActionUpdateThread.BGT

    override fun update(e: AnActionEvent) {
        val vf = e.getData(CommonDataKeys.VIRTUAL_FILE)
        val isLakehouseDir = vf != null &&
            vf.isDirectory &&
            (vf.findChild("_delta_log") != null || vf.findChild("metadata") != null)
        e.presentation.isEnabledAndVisible = isLakehouseDir
    }

    override fun actionPerformed(e: AnActionEvent) {
        val project = e.project ?: return
        val vf = e.getData(CommonDataKeys.VIRTUAL_FILE) ?: return
        if (!vf.isDirectory) return

        val toolWindow = ToolWindowManager.getInstance(project).getToolWindow("Lakehouse Lens")
        toolWindow?.show {
            LakehouseProjectService.getInstance(project).inspectLocalTable(Path.of(vf.path))
        } ?: LakehouseProjectService.getInstance(project).inspectLocalTable(Path.of(vf.path))
    }
}
