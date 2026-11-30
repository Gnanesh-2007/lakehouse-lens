dependencies {
    api(project(":core-model"))
    api(project(":engine-storage"))

    implementation("org.apache.iceberg:iceberg-api:1.12.0")
    implementation("org.apache.iceberg:iceberg-core:1.12.0")
    implementation("org.apache.iceberg:iceberg-common:1.12.0")
    implementation("org.apache.iceberg:iceberg-bundled-guava:1.12.0")

    implementation("org.xerial.snappy:snappy-java:1.1.10.12")
}
