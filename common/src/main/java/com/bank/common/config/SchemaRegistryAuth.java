package com.bank.common.config;

import java.util.HashMap;
import java.util.Map;

/**
 * Authentication configuration helpers for Confluent Schema Registry.
 * Supports multiple authentication methods:
 * <ul>
 *   <li>Confluent Cloud - API Key authentication</li>
 *   <li>Confluent Platform - mTLS certificate authentication</li>
 *   <li>Confluent Platform - RBAC/OAuth token authentication</li>
 *   <li>Local Development - No authentication</li>
 * </ul>
 */
public final class SchemaRegistryAuth {

    private SchemaRegistryAuth() {
        // Utility class - no instantiation
    }

    /**
     * Creates authentication configuration for Confluent Cloud Schema Registry.
     * Uses API Key + Secret for basic authentication.
     *
     * @param apiKey    Confluent Cloud API Key
     * @param apiSecret Confluent Cloud API Secret
     * @return Configuration map to be merged with producer/consumer properties
     */
    public static Map<String, String> forConfluentCloud(String apiKey, String apiSecret) {
        return Map.of(
            "basic.auth.credentials.source", "USER_INFO",
            "basic.auth.user.info", apiKey + ":" + apiSecret
        );
    }

    /**
     * Creates authentication configuration for Confluent Platform with mTLS.
     * Uses client certificates for mutual TLS authentication.
     *
     * @param keystorePath       Path to the keystore file containing client certificate
     * @param keystorePassword   Keystore password
     * @param truststorePath     Path to the truststore file containing CA certificates
     * @param truststorePassword Truststore password
     * @return Configuration map for mTLS authentication
     */
    public static Map<String, String> forPlatformMTLS(
            String keystorePath,
            String keystorePassword,
            String truststorePath,
            String truststorePassword) {
        Map<String, String> config = new HashMap<>();
        config.put("schema.registry.ssl.keystore.location", keystorePath);
        config.put("schema.registry.ssl.keystore.password", keystorePassword);
        config.put("schema.registry.ssl.truststore.location", truststorePath);
        config.put("schema.registry.ssl.truststore.password", truststorePassword);
        return config;
    }

    /**
     * Creates authentication configuration for Confluent Platform with RBAC/OAuth.
     * Uses a static bearer token for authentication.
     *
     * @param token OAuth bearer token
     * @return Configuration map for OAuth authentication
     */
    public static Map<String, String> forPlatformOAuth(String token) {
        return Map.of(
            "bearer.auth.credentials.source", "STATIC_TOKEN",
            "bearer.auth.token", token
        );
    }

    /**
     * Creates authentication configuration for Confluent Platform with SASL/PLAIN.
     * Used when Schema Registry is configured with SASL authentication.
     *
     * @param username SASL username
     * @param password SASL password
     * @return Configuration map for SASL authentication
     */
    public static Map<String, String> forPlatformSASL(String username, String password) {
        return Map.of(
            "basic.auth.credentials.source", "USER_INFO",
            "basic.auth.user.info", username + ":" + password
        );
    }

    /**
     * Creates empty configuration for local development (no authentication).
     *
     * @return Empty configuration map
     */
    public static Map<String, String> forLocalDevelopment() {
        return Map.of();
    }

    /**
     * Creates authentication configuration from environment variables.
     * Supports automatic detection of Confluent Cloud vs Platform.
     * 
     * <p>Environment variables:</p>
     * <ul>
     *   <li>SR_AUTH_TYPE - "cloud", "mtls", "oauth", or "none"</li>
     *   <li>For Cloud: CONFLUENT_CLOUD_API_KEY, CONFLUENT_CLOUD_API_SECRET</li>
     *   <li>For mTLS: SR_KEYSTORE_PATH, SR_KEYSTORE_PASSWORD, SR_TRUSTSTORE_PATH, SR_TRUSTSTORE_PASSWORD</li>
     *   <li>For OAuth: SR_OAUTH_TOKEN</li>
     * </ul>
     *
     * @return Configuration map based on environment variables
     * @throws IllegalStateException if required environment variables are missing
     */
    public static Map<String, String> fromEnvironment() {
        String authType = System.getenv().getOrDefault("SR_AUTH_TYPE", "none");
        
        switch (authType.toLowerCase()) {
            case "cloud":
                String apiKey = requireEnvVar("CONFLUENT_CLOUD_API_KEY");
                String apiSecret = requireEnvVar("CONFLUENT_CLOUD_API_SECRET");
                return forConfluentCloud(apiKey, apiSecret);
                
            case "mtls":
                return forPlatformMTLS(
                    requireEnvVar("SR_KEYSTORE_PATH"),
                    requireEnvVar("SR_KEYSTORE_PASSWORD"),
                    requireEnvVar("SR_TRUSTSTORE_PATH"),
                    requireEnvVar("SR_TRUSTSTORE_PASSWORD")
                );
                
            case "oauth":
                return forPlatformOAuth(requireEnvVar("SR_OAUTH_TOKEN"));
                
            case "sasl":
                return forPlatformSASL(
                    requireEnvVar("SR_SASL_USERNAME"),
                    requireEnvVar("SR_SASL_PASSWORD")
                );
                
            case "none":
            default:
                return forLocalDevelopment();
        }
    }

    private static String requireEnvVar(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Required environment variable not set: " + name);
        }
        return value;
    }
}
