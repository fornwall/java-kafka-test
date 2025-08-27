plugins {
    id("java")
}

group = "net.fornwall"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(platform("org.junit:junit-bom:5.13.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.testcontainers:kafka:1.21.3")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    implementation("org.apache.kafka:kafka-clients:4.0.0")
}

tasks.test {
    useJUnitPlatform()
}