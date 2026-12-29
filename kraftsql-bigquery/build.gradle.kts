project.description = "KraftSQL BigQuery Connector"

plugins {
    id(libs.plugins.kotlin.jvm.get().pluginId)
    `java-library`
    idea
    id("integration-testing")
    alias(libs.plugins.dokka.javadoc)
    alias(libs.plugins.kover)
    id("kraftsql-publishing")
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25).also { version ->
            sourceSets
                .flatMap { listOf(it.compileClasspathConfigurationName, it.runtimeClasspathConfigurationName) }
                .forEach { configurations.named(it) { attributes.attribute(TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE, version.asInt()) } }
        }
    }
    tasks.test {
        useJUnitPlatform()
        jvmArgs("-XX:+EnableDynamicAgentLoading")
    }
    tasks.integrationTest {
        environment("KRAFTSQL_BIGQUERY_RETRIES_MAX_ATTEMPTS", 2)
    }
}

dependencies {
    api(libs.kraftsql.core)
    api(platform(libs.google.cloud.libraries.bom))
    api(libs.bigquery.client)

    testImplementation(libs.junit.api)
    testImplementation(libs.kotest.assertions.core)
    testImplementation(libs.mockk)
    testRuntimeOnly(libs.junit.engine)
    testRuntimeOnly(libs.junit.platform.launcher)

    "integrationTestImplementation"(libs.junit.platform.suite)
    "integrationTestImplementation"(project(":kraftsql-bigquery"))
    "integrationTestImplementation"(libs.kraftsql.core) {
        capabilities { requireCapability("${group}:kraftsql-reference-test:${version}") }
    }
}
