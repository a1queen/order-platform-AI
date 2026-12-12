package com.orderplatform.payment_service.architecture;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.library.GeneralCodingRules;
import jakarta.persistence.Entity;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

@AnalyzeClasses(
		packages = "com.orderplatform.payment_service",
		importOptions = ImportOption.DoNotIncludeTests.class
)
class HexagonalArchitectureTest {

	// TODO(M3-Step1): remove allowEmptyShould(true) once domain classes are added.
	@ArchTest
	static final ArchRule domainShouldOnlyDependOnJavaAndDomain =
			classes().that().resideInAPackage("..domain..")
					.should().onlyDependOnClassesThat()
					.resideInAnyPackage("java..", "..domain..")
					.allowEmptyShould(true);

	// TODO(M3-Step1/Step2): remove allowEmptyShould(true) once application ports/services are added.
	@ArchTest
	static final ArchRule applicationShouldOnlyDependOnJavaDomainAndApplication =
			classes().that().resideInAPackage("..application..")
					.should().onlyDependOnClassesThat()
					.resideInAnyPackage("java..", "..domain..", "..application..")
					.allowEmptyShould(true);

	// TODO(M3-Step3): remove allowEmptyShould(true) once REST API classes are added.
	@ArchTest
	static final ArchRule apiShouldNotDependOnInfrastructureOrPersistenceOrKafka =
			noClasses().that().resideInAPackage("..api..")
					.should().dependOnClassesThat()
					.resideInAnyPackage(
							"..infrastructure..",
							"jakarta.persistence..",
							"org.apache.kafka..",
							"org.springframework.kafka..",
							"org.springframework.jdbc.."
					)
					.allowEmptyShould(true);

	// TODO(M3-Step1): remove allowEmptyShould(true) once JPA @Entity classes are added.
	@ArchTest
	static final ArchRule jpaEntitiesShouldResideOnlyInInfrastructurePersistence =
			classes().that().areAnnotatedWith(Entity.class)
					.should().resideInAPackage("..infrastructure.persistence..")
					.allowEmptyShould(true);

	// TODO(M3-Step1): remove allowEmptyShould(true) once top-level subpackages contain compiled classes.
	@ArchTest
	static final ArchRule topLevelPackagesShouldBeFreeOfCycles =
			slices().matching("com.orderplatform.payment_service.(*)..")
					.should().beFreeOfCycles()
					.allowEmptyShould(true);

	// TODO(M3-Step1): remove allowEmptyShould(true) once production classes declare fields (rule targets fields).
	@ArchTest
	static final ArchRule noFieldInjection =
			GeneralCodingRules.NO_CLASSES_SHOULD_USE_FIELD_INJECTION
					.allowEmptyShould(true);

	@ArchTest
	static final ArchRule noStandardStreams =
			GeneralCodingRules.NO_CLASSES_SHOULD_ACCESS_STANDARD_STREAMS;

	@ArchTest
	static final ArchRule noJavaUtilLogging =
			GeneralCodingRules.NO_CLASSES_SHOULD_USE_JAVA_UTIL_LOGGING;

}
