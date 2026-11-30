dependencies {
    api(project(":core-model"))
    api(project(":engine-storage"))

    implementation(platform("dev.hardwood:hardwood-bom:1.1.0.CR1"))
    implementation("dev.hardwood:hardwood-core")

    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.5")
    implementation("org.xerial.snappy:snappy-java:1.1.10.12")
    implementation("com.github.luben:zstd-jni:1.5.7-28")
}
