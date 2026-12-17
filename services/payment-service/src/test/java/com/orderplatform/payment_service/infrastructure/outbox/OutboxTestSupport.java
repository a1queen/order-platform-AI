package com.orderplatform.payment_service.infrastructure.outbox;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SchemaRegistryConfig;
import com.networknt.schema.SpecificationVersion;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import static org.assertj.core.api.Assertions.assertThat;

final class OutboxTestSupport {

	private OutboxTestSupport() {
	}

	static String readClasspathResource(String classpathResource) {
		if (classpathResource == null || classpathResource.isBlank()) {
			throw new IllegalArgumentException("Classpath resource path must not be null or blank");
		}
		String normalizedPath = classpathResource.startsWith("/") ? classpathResource.substring(1) : classpathResource;
		if (normalizedPath.isBlank() || normalizedPath.startsWith("/")) {
			throw new IllegalArgumentException(
					"Classpath resource path must reference a specific resource: " + classpathResource
			);
		}
		try (InputStream inputStream = OutboxTestSupport.class.getClassLoader().getResourceAsStream(normalizedPath)) {
			if (inputStream == null) {
				throw new IllegalStateException("Required classpath resource not found: " + classpathResource);
			}
			return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
		}
		catch (IOException ex) {
			throw new UncheckedIOException("Failed to read classpath resource: " + classpathResource, ex);
		}
	}

	/**
	 * Loads and initializes an offline Draft 2020-12 JSON Schema from the classpath.
	 * <p>
	 * Draft 2020-12 format assertions default to {@code false} at the registry level
	 * ({@link SchemaRegistryConfig#isFormatAssertionsEnabled()}); callers requiring format validation must enable it
	 * per validation call via {@code ExecutionConfig}.
	 */
	static Schema loadOfflineDraft202012Schema(String schemaResource) {
		String schemaJson = readClasspathResource(schemaResource);
		SchemaRegistryConfig config = SchemaRegistryConfig.builder()
				.formatAssertionsEnabled(false)
				.build();
		SchemaRegistry registry = SchemaRegistry.withDefaultDialect(
				SpecificationVersion.DRAFT_2020_12,
				builder -> builder
						.schemaRegistryConfig(config)
						.schemaLoader(loader -> loader.fetchRemoteResources(false))
		);
		Schema schema = registry.getSchema(schemaJson, InputFormat.JSON);
		schema.initializeValidators();
		return schema;
	}

	static void assertSingleUtf8Header(Headers headers, String name, String expected) {
		Objects.requireNonNull(name, "name must not be null");
		Objects.requireNonNull(expected, "expected must not be null");
		assertThat(headers).isNotNull();
		assertThat(headers.headers(name)).hasSize(1);
		Header header = headers.lastHeader(name);
		assertThat(header).isNotNull();
		assertThat(header.value()).isEqualTo(expected.getBytes(StandardCharsets.UTF_8));
	}

}
