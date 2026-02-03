package com.bank.common.util;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Utility class for loading Avro schemas from various sources.
 * 
 * <h2>Schema Registration</h2>
 * <p>This class does NOT provide schema registration methods.
 * Schemas should be registered via CI/CD pipelines using curl:</p>
 * <pre>
 * # Test compatibility
 * curl -X POST "$SR_URL/compatibility/subjects/my-topic-value/versions/latest" \
 *   -H "Content-Type: application/vnd.schemaregistry.v1+json" \
 *   -d @schema.json
 * 
 * # Register schema
 * curl -X POST "$SR_URL/subjects/my-topic-value/versions" \
 *   -H "Content-Type: application/vnd.schemaregistry.v1+json" \
 *   -d @schema.json
 * </pre>
 */
public final class SchemaLoader {

    private static final Logger log = LoggerFactory.getLogger(SchemaLoader.class);

    private SchemaLoader() {
        // Utility class - no instantiation
    }

    // =========================================================================
    // Schema Loading (from local sources)
    // =========================================================================

    /**
     * Loads a schema from the classpath.
     *
     * @param resourcePath Path to the schema resource (e.g., "com/bank/common/Address.avsc")
     * @return Parsed Avro Schema
     * @throws IOException if the resource cannot be read
     */
    public static Schema loadFromClasspath(String resourcePath) throws IOException {
        try (InputStream is = SchemaLoader.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (is == null) {
                throw new IOException("Schema resource not found: " + resourcePath);
            }
            String schemaJson = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            return new Schema.Parser().parse(schemaJson);
        }
    }

    /**
     * Loads a schema from a file path.
     *
     * @param filePath Path to the schema file
     * @return Parsed Avro Schema
     * @throws IOException if the file cannot be read
     */
    public static Schema loadFromFile(Path filePath) throws IOException {
        String schemaJson = Files.readString(filePath, StandardCharsets.UTF_8);
        return new Schema.Parser().parse(schemaJson);
    }

    /**
     * Parses a schema from a JSON string.
     *
     * @param schemaJson JSON representation of the schema
     * @return Parsed Avro Schema
     */
    public static Schema parseSchema(String schemaJson) {
        return new Schema.Parser().parse(schemaJson);
    }

    // =========================================================================
    // Schema Registry Queries (read-only)
    // =========================================================================

    /**
     * Gets the latest schema version for a subject.
     *
     * @param client  Schema Registry client
     * @param subject Subject name
     * @return Latest version number
     * @throws IOException          if there's a network error
     * @throws RestClientException  if the subject doesn't exist or other error
     */
    public static int getLatestVersion(
            SchemaRegistryClient client,
            String subject) throws IOException, RestClientException {
        
        return client.getLatestSchemaMetadata(subject).getVersion();
    }

    /**
     * Gets the schema ID for a specific version.
     *
     * @param client  Schema Registry client
     * @param subject Subject name
     * @param version Version number
     * @return Schema ID
     * @throws IOException          if there's a network error
     * @throws RestClientException  if the subject/version doesn't exist
     */
    public static int getSchemaId(
            SchemaRegistryClient client,
            String subject,
            int version) throws IOException, RestClientException {
        
        return client.getSchemaMetadata(subject, version).getId();
    }

    /**
     * Checks if a subject exists in Schema Registry.
     *
     * @param client  Schema Registry client
     * @param subject Subject name to check
     * @return true if the subject exists
     */
    public static boolean subjectExists(
            SchemaRegistryClient client,
            String subject) {
        try {
            client.getLatestSchemaMetadata(subject);
            return true;
        } catch (RestClientException e) {
            if (e.getStatus() == 404) {
                return false;
            }
            throw new RuntimeException("Error checking subject existence", e);
        } catch (IOException e) {
            throw new RuntimeException("Error checking subject existence", e);
        }
    }
}
