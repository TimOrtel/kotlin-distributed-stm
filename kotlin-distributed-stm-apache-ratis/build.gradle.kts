plugins {
    id("buildsrc.convention.kotlin-jvm")
    `java-library`
}

dependencies {
    api(project(":kotlin-distributed-stm-core"))
    implementation(libs.bundles.kotlinxEcosystem)
    implementation(libs.ratisServer)
    implementation(libs.ratisGrpc)
    runtimeOnly(libs.ratisMetricsDefault)
    testImplementation(kotlin("test"))
}
