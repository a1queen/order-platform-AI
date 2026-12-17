package com.orderplatform.payment_service.infrastructure.outbox;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentEventContractTest {

	private static final String EXAMPLES_DIRECTORY = "contracts/events/examples";
	private static final Pattern EXAMPLE_FILE_PATTERN = Pattern.compile("^(.+)\\.v(\\d+)\\.(valid|invalid).*\\.json$");
	private static final Map<String, Schema> SCHEMAS = new ConcurrentHashMap<>();
	private static final ClassLoader CLASS_LOADER = PaymentEventContractTest.class.getClassLoader();

	@ParameterizedTest(name = "{0}")
	@MethodSource("contractExamples")
	void validatesEveryFixtureAgainstItsVersionedClasspathSchema(ContractExample example) {
		Schema schema = SCHEMAS.computeIfAbsent(example.schemaResource(), OutboxTestSupport::loadOfflineDraft202012Schema);
		String fixtureJson = OutboxTestSupport.readClasspathResource(example.fixtureResource());
		for (boolean formatAssertionsEnabled : List.of(false, true)) {
			List<Error> errors = schema.validate(
					fixtureJson,
					InputFormat.JSON,
					context -> context.executionConfig(config -> config.formatAssertionsEnabled(formatAssertionsEnabled))
			);

			if (example.valid()) {
				assertThat(errors)
						.as("valid fixture %s must pass with formatAssertionsEnabled=%s",
								example.fileName(), formatAssertionsEnabled)
						.isEmpty();
			}
			else {
				assertThat(errors)
						.as("invalid fixture %s must fail with formatAssertionsEnabled=%s",
								example.fileName(), formatAssertionsEnabled)
						.isNotEmpty();
			}
		}
	}

	static Stream<Arguments> contractExamples() {
		return discoverExamples().stream().map(Arguments::of);
	}

	private static List<ContractExample> discoverExamples() {
		Path examplesPath = classpathDirectory(EXAMPLES_DIRECTORY);
		try (Stream<Path> files = Files.list(examplesPath)) {
			List<ContractExample> examples = files
					.filter(Files::isRegularFile)
					.filter(path -> path.getFileName().toString().endsWith(".json"))
					.sorted()
					.map(path -> contractExample(path.getFileName().toString()))
					.toList();
			if (examples.isEmpty()) {
				throw new IllegalStateException("No contract example JSON files found in classpath directory: "
						+ EXAMPLES_DIRECTORY);
			}
			return examples;
		}
		catch (IOException ex) {
			throw new UncheckedIOException("Failed to list contract examples in " + EXAMPLES_DIRECTORY, ex);
		}
	}

	private static ContractExample contractExample(String fileName) {
		Matcher matcher = EXAMPLE_FILE_PATTERN.matcher(fileName);
		if (!matcher.matches()) {
			throw new IllegalStateException("Contract example does not match the required naming pattern: " + fileName);
		}

		String eventName = matcher.group(1);
		String schemaVersion = matcher.group(2);
		String schemaResource = "contracts/events/" + eventName + ".v" + schemaVersion + ".schema.json";
		if (CLASS_LOADER.getResource(schemaResource) == null) {
			throw new IllegalStateException(
					"Required schema classpath resource not found for example " + fileName + ": " + schemaResource
			);
		}

		return new ContractExample(
				fileName,
				EXAMPLES_DIRECTORY + "/" + fileName,
				schemaResource,
				"valid".equals(matcher.group(3))
		);
	}

	private static Path classpathDirectory(String classpathDirectory) {
		try {
			var resource = CLASS_LOADER.getResource(classpathDirectory);
			if (resource == null) {
				throw new IllegalStateException("Required classpath directory not found: " + classpathDirectory);
			}
			Path path = Path.of(resource.toURI());
			if (!Files.isDirectory(path)) {
				throw new IllegalStateException("Required classpath resource is not a directory: " + classpathDirectory);
			}
			return path;
		}
		catch (URISyntaxException ex) {
			throw new IllegalStateException("Invalid URI for classpath directory: " + classpathDirectory, ex);
		}
	}

	private record ContractExample(String fileName, String fixtureResource, String schemaResource, boolean valid) {
	}

}