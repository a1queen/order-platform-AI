package com.orderplatform.order_service.architecture;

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
        packages = "com.orderplatform.order_service",
        importOptions = ImportOption.DoNotIncludeTests.class
)
class HexagonalArchitectureTest {

    @ArchTest
    static final ArchRule domainShouldOnlyDependOnJavaAndDomain =
            classes().that().resideInAPackage("..domain..")
                    .should().onlyDependOnClassesThat()
                    .resideInAnyPackage("java..", "..domain..");

    @ArchTest
    static final ArchRule applicationShouldOnlyDependOnJavaDomainAndApplication =
            classes().that().resideInAPackage("..application..")
                    .should().onlyDependOnClassesThat()
                    .resideInAnyPackage("java..", "..domain..", "..application..");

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
                    );

    @ArchTest
    static final ArchRule jpaEntitiesShouldResideOnlyInInfrastructurePersistence =
            classes().that().areAnnotatedWith(Entity.class)
                    .should().resideInAPackage("..infrastructure.persistence..");

    @ArchTest
    static final ArchRule topLevelPackagesShouldBeFreeOfCycles =
            slices().matching("com.orderplatform.order_service.(*)..")
                    .should().beFreeOfCycles();

    @ArchTest
    static final ArchRule noFieldInjection =
            GeneralCodingRules.NO_CLASSES_SHOULD_USE_FIELD_INJECTION;

    @ArchTest
    static final ArchRule noStandardStreams =
            GeneralCodingRules.NO_CLASSES_SHOULD_ACCESS_STANDARD_STREAMS;

    @ArchTest
    static final ArchRule noJavaUtilLogging =
            GeneralCodingRules.NO_CLASSES_SHOULD_USE_JAVA_UTIL_LOGGING;
}