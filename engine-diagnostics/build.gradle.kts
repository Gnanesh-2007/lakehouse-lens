dependencies {
    api(project(":core-model"))
    api(project(":engine-storage"))
    api(project(":engine-iceberg"))
    api(project(":engine-delta"))

    implementation("org.apache.iceberg:iceberg-api:1.12.0")
    implementation("org.apache.iceberg:iceberg-core:1.12.0")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.5")

    // Test-only: seeds a real S3-compatible object store independently of the code under test.
    testImplementation(platform("software.amazon.awssdk:bom:2.59.7"))
    testImplementation("software.amazon.awssdk:s3") {
        exclude(group = "software.amazon.awssdk", module = "netty-nio-client")
        exclude(group = "software.amazon.awssdk", module = "apache-client")
        exclude(group = "software.amazon.awssdk", module = "apache5-client")
    }
    testImplementation("software.amazon.awssdk:url-connection-client")
}
