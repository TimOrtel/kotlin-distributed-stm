plugins {
    id("buildsrc.convention.kotlin-jvm")
    alias(libs.plugins.kotlinPluginSerialization)
}

dependencies {
    testImplementation(project(":kotlin-distributed-stm-core"))
    testImplementation(project(":kotlin-distributed-stm-apache-ratis"))
    testImplementation(libs.bundles.kotlinxEcosystem)
    testImplementation(kotlin("test"))
}
