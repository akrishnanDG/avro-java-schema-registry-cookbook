package com.bank.ch08;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * A resilient Schema Registry client with local cache fallback.
 * 
 * <p>During Schema Registry outages, this client continues to function
 * using locally cached schemas. This provides graceful degradation
 * instead of complete failure.</p>
 * 
 * <h2>Behavior</h2>
 * <ul>
 *   <li>Normal: Fetches from Schema Registry, caches locally</li>
 *   <li>SR Down: Returns cached schema if available</li>
 *   <li>SR Down + Not Cached: Throws exception (no degradation possible)</li>
 * </ul>
 */
public class ResilientSchemaRegistryClient {

    private static final Logger log = LoggerFactory.getLogger(ResilientSchemaRegistryClient.class);

    private final SchemaRegistryClient primaryClient;
    private final Cache<Integer, ParsedSchema> localSchemaCache;
    private final Duration cacheExpiration;

    /**
     * Creates a resilient client with default settings.
     *
     * @param schemaRegistryUrl Schema Registry URL
     */
    public ResilientSchemaRegistryClient(String schemaRegistryUrl) {
        this(schemaRegistryUrl, Duration.ofHours(24), 10000);
    }

    /**
     * Creates a resilient client with custom settings.
     *
     * @param schemaRegistryUrl Schema Registry URL
     * @param cacheExpiration   How long to keep schemas in local cache
     * @param maxCacheSize      Maximum number of schemas to cache
     */
    public ResilientSchemaRegistryClient(
            String schemaRegistryUrl,
            Duration cacheExpiration,
            int maxCacheSize) {
        
        this.primaryClient = new CachedSchemaRegistryClient(schemaRegistryUrl, 1000);
        this.cacheExpiration = cacheExpiration;
        this.localSchemaCache = CacheBuilder.newBuilder()
            .maximumSize(maxCacheSize)
            .expireAfterWrite(cacheExpiration.toMinutes(), TimeUnit.MINUTES)
            .recordStats()
            .build();
    }

    /**
     * Gets a schema by ID with resilient fallback.
     */
    public ParsedSchema getSchemaById(int schemaId) throws IOException, RestClientException {
        try {
            // Try primary client first
            ParsedSchema schema = primaryClient.getSchemaById(schemaId);
            
            // Cache for fallback
            localSchemaCache.put(schemaId, schema);
            
            return schema;
            
        } catch (RestClientException e) {
            if (isTransientError(e)) {
                log.warn("Schema Registry unavailable, attempting fallback for ID: {}", schemaId);
                return getFromCacheOrThrow(schemaId, e);
            }
            throw e;
            
        } catch (IOException e) {
            log.warn("Network error reaching Schema Registry, attempting fallback for ID: {}", schemaId);
            return getFromCacheOrThrow(schemaId, e);
        }
    }

    private ParsedSchema getFromCacheOrThrow(int schemaId, Exception originalException) 
            throws IOException, RestClientException {
        
        ParsedSchema cached = localSchemaCache.getIfPresent(schemaId);
        
        if (cached != null) {
            log.info("Returning cached schema for ID: {} (graceful degradation)", schemaId);
            return cached;
        }
        
        log.error("Schema ID {} not in cache, cannot degrade gracefully", schemaId);
        
        if (originalException instanceof RestClientException) {
            throw (RestClientException) originalException;
        }
        throw (IOException) originalException;
    }

    private boolean isTransientError(RestClientException e) {
        int status = e.getStatus();
        return status >= 500 || status == 429;  // Server errors or rate limiting
    }

    /**
     * Pre-warms the cache with specific schema IDs.
     * Call this during application startup.
     */
    public void prewarmCache(int... schemaIds) {
        log.info("Pre-warming schema cache with {} schemas", schemaIds.length);
        
        for (int schemaId : schemaIds) {
            try {
                ParsedSchema schema = primaryClient.getSchemaById(schemaId);
                localSchemaCache.put(schemaId, schema);
                log.debug("Cached schema ID: {}", schemaId);
            } catch (Exception e) {
                log.warn("Failed to pre-warm schema ID: {}", schemaId, e);
            }
        }
        
        log.info("Cache pre-warming complete. Cached: {}", localSchemaCache.size());
    }

    /**
     * Returns cache statistics for monitoring.
     */
    public CacheStats getCacheStats() {
        var stats = localSchemaCache.stats();
        return new CacheStats(
            localSchemaCache.size(),
            stats.hitCount(),
            stats.missCount(),
            stats.hitRate()
        );
    }

    public record CacheStats(
        long size,
        long hitCount,
        long missCount,
        double hitRate
    ) {}

    /**
     * Demonstrates the resilient client.
     */
    public static void main(String[] args) {
        log.info("=== Resilient Schema Registry Client ===");
        log.info("");
        log.info("This client provides graceful degradation during Schema Registry outages.");
        log.info("");
        log.info("Usage:");
        log.info("  ResilientSchemaRegistryClient client = new ResilientSchemaRegistryClient(url);");
        log.info("  ");
        log.info("  // Pre-warm cache at startup");
        log.info("  client.prewarmCache(42, 43, 44);");
        log.info("  ");
        log.info("  // Get schema - falls back to cache if SR is down");
        log.info("  ParsedSchema schema = client.getSchemaById(42);");
        log.info("");
        log.info("Benefits:");
        log.info("  - Existing messages continue to be processed during SR outage");
        log.info("  - No need to wait for SR recovery for cached schemas");
        log.info("  - Monitoring via cache stats");
        log.info("");
        log.info("Limitations:");
        log.info("  - New schemas (not in cache) will fail during outage");
        log.info("  - Schema registration still requires SR availability");
    }
}
