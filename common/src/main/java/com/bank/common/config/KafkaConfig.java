package com.bank.common.config;

import java.util.Optional;

/**
 * Centralized configuration for Kafka and Schema Registry connections.
 * Supports both environment-based configuration and builder pattern.
 */
public class KafkaConfig {

    private final String bootstrapServers;
    private final String schemaRegistryUrl;
    private final String environment;

    private KafkaConfig(Builder builder) {
        this.bootstrapServers = builder.bootstrapServers;
        this.schemaRegistryUrl = builder.schemaRegistryUrl;
        this.environment = builder.environment;
    }

    // =========================================================================
    // Factory Methods
    // =========================================================================

    /**
     * Creates configuration for local Docker Compose environment.
     */
    public static KafkaConfig forLocalDevelopment() {
        return new Builder()
            .bootstrapServers("localhost:9092")
            .schemaRegistryUrl("http://localhost:8081")
            .environment("local")
            .build();
    }

    /**
     * Creates configuration from environment variables.
     * 
     * <p>Required environment variables:</p>
     * <ul>
     *   <li>KAFKA_BOOTSTRAP_SERVERS</li>
     *   <li>SCHEMA_REGISTRY_URL</li>
     * </ul>
     * 
     * <p>Optional:</p>
     * <ul>
     *   <li>ENVIRONMENT (defaults to "production")</li>
     * </ul>
     */
    public static KafkaConfig fromEnvironment() {
        return new Builder()
            .bootstrapServers(getRequiredEnv("KAFKA_BOOTSTRAP_SERVERS"))
            .schemaRegistryUrl(getRequiredEnv("SCHEMA_REGISTRY_URL"))
            .environment(getOptionalEnv("ENVIRONMENT").orElse("production"))
            .build();
    }

    /**
     * Creates configuration from environment with local fallback.
     * Useful for development where environment variables may not be set.
     */
    public static KafkaConfig fromEnvironmentOrLocal() {
        try {
            return fromEnvironment();
        } catch (IllegalStateException e) {
            return forLocalDevelopment();
        }
    }

    // =========================================================================
    // Getters
    // =========================================================================

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public String getSchemaRegistryUrl() {
        return schemaRegistryUrl;
    }

    public String getEnvironment() {
        return environment;
    }

    public boolean isLocal() {
        return "local".equalsIgnoreCase(environment);
    }

    public boolean isProduction() {
        return "production".equalsIgnoreCase(environment);
    }

    // =========================================================================
    // Builder
    // =========================================================================

    public static class Builder {
        private String bootstrapServers;
        private String schemaRegistryUrl;
        private String environment = "local";

        public Builder bootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
            return this;
        }

        public Builder schemaRegistryUrl(String schemaRegistryUrl) {
            this.schemaRegistryUrl = schemaRegistryUrl;
            return this;
        }

        public Builder environment(String environment) {
            this.environment = environment;
            return this;
        }

        public KafkaConfig build() {
            if (bootstrapServers == null || bootstrapServers.isBlank()) {
                throw new IllegalStateException("bootstrapServers is required");
            }
            if (schemaRegistryUrl == null || schemaRegistryUrl.isBlank()) {
                throw new IllegalStateException("schemaRegistryUrl is required");
            }
            return new KafkaConfig(this);
        }
    }

    // =========================================================================
    // Utility Methods
    // =========================================================================

    private static String getRequiredEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Required environment variable not set: " + name);
        }
        return value;
    }

    private static Optional<String> getOptionalEnv(String name) {
        String value = System.getenv(name);
        return (value == null || value.isBlank()) ? Optional.empty() : Optional.of(value);
    }

    @Override
    public String toString() {
        return String.format("KafkaConfig{environment='%s', bootstrap='%s', schemaRegistry='%s'}",
            environment, bootstrapServers, schemaRegistryUrl);
    }
}
