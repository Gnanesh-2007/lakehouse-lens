pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

plugins {
    id("org.jetbrains.intellij.platform.settings") version "2.20.1"
}

rootProject.name = "lakehouse-lens"

include(
    ":core-model",
    ":engine-storage",
    ":engine-iceberg",
    ":engine-delta",
    ":engine-diagnostics",
    ":ide-plugin",
)
