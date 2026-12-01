import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.jetbrains.kotlin.gradle.dsl.KotlinVersion
import org.jetbrains.kotlin.gradle.tasks.KotlinCompile
import java.util.zip.ZipFile

plugins {
    kotlin("jvm") version "2.1.20" apply false
}

subprojects {
    apply(plugin = "org.jetbrains.kotlin.jvm")

    group = "com.lakehouselens"
    version = "0.1.2"

    repositories {
        mavenCentral()
    }

    extensions.configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(21))
        }
    }

    tasks.withType<KotlinCompile>().configureEach {
        compilerOptions {
            jvmTarget.set(JvmTarget.JVM_21)
            languageVersion.set(KotlinVersion.KOTLIN_2_0)
            apiVersion.set(KotlinVersion.KOTLIN_2_0)
            freeCompilerArgs.add("-Xjsr305=strict")
        }
    }

    dependencies {
        "testImplementation"(platform("org.junit:junit-bom:5.14.4"))
        "testImplementation"("org.junit.jupiter:junit-jupiter")
        "testRuntimeOnly"("org.junit.platform:junit-platform-launcher")
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        maxHeapSize = "1g"
    }

    if (project.name != "ide-plugin") {
        dependencies {
            "implementation"(kotlin("stdlib"))
        }
        val runtimeCp = configurations.named("runtimeClasspath")
        val modulePath = project.path
        tasks.register("verifyNoHadoopOnRuntime") {
            group = "verification"
            description = "Verifies zero org.apache.hadoop artifacts or classes exist on this module's runtimeClasspath."
            inputs.files(runtimeCp)

            doLast {
                val violations = mutableListOf<String>()
                val files = inputs.files.files
                files.forEach { file ->
                    if (file.name.contains("hadoop", ignoreCase = true)) {
                        violations += "$modulePath: disallowed Hadoop jar ${file.name}"
                    }
                    if (file.exists() && file.extension.equals("jar", ignoreCase = true)) {
                        ZipFile(file).use { zip ->
                            val hasHadoopClass = zip.entries().asSequence().any { entry ->
                                entry.name.startsWith("org/apache/hadoop/")
                            }
                            if (hasHadoopClass) {
                                violations += "$modulePath: jar ${file.name} contains org/apache/hadoop/ classes"
                            }
                        }
                    }
                }
                if (violations.isNotEmpty()) {
                    throw GradleException(
                        "Hadoop classes/artifacts found on production runtimeClasspath:\n" +
                            violations.joinToString("\n")
                    )
                }
                println("OK $modulePath: Zero org.apache.hadoop artifacts or classes on runtimeClasspath (${files.size} entries checked).")
            }
        }
    }
}

tasks.register("verifyNoHadoopOnRuntime") {
    group = "verification"
    description = "Runs verifyNoHadoopOnRuntime across all core engine subprojects."
    dependsOn(subprojects.filter { it.name != "ide-plugin" }.map { "${it.path}:verifyNoHadoopOnRuntime" })
}
