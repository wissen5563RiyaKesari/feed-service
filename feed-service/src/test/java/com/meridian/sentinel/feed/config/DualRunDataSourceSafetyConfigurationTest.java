package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import javax.sql.DataSource;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

class DualRunDataSourceSafetyConfigurationTest {
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(DualRunDataSourceSafetyConfiguration.class, DataSourceConfiguration.class)
            .withPropertyValues("sentinel.feed.store.enabled=true", "sentinel.feed.dual-run.enabled=true",
                    "sentinel.feed.dual-run.store-schema=sentinel_dual",
                    "sentinel.feed.dual-run.normal-store-schema=public");

    @Test
    void acceptsMatchingIsolatedPostgresSchema() {
        runner.run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    void rejectsMissingOrMatchingNormalSchema() {
        runner.withPropertyValues("sentinel.feed.dual-run.normal-store-schema=")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("explicit normal-store-schema");
                });
        runner.withPropertyValues("sentinel.feed.dual-run.normal-store-schema=sentinel_dual")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("schemas must differ");
                });
    }

    @Test
    void rejectsWrongPoolOrLiquibaseSchema() {
        runner.withPropertyValues("sentinel.feed.dual-run.store-schema=other")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("Hikari datasource configured");
                });
        runner.withPropertyValues("spring.liquibase.default-schema=public")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("Liquibase schemas");
                });
        runner.withPropertyValues("spring.liquibase.liquibase-schema=public")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("Liquibase schemas");
                });
        runner.withPropertyValues("spring.liquibase.url=jdbc:postgresql://localhost/other")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("guarded datasource");
                });
        runner.withPropertyValues("test.connection-init-sql=SET search_path TO public")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("connection-init-sql");
                });
    }

    @Test
    void rejectsSearchPathWithNormalSchemaFallback() {
        runner.withPropertyValues("test.search-path=sentinel_dual, public")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("search_path must contain only");
                });
    }

    @Test
    void rejectsUnsupportedDataSourceOrDatabaseAndWrongSelectedSchema() {
        new ApplicationContextRunner().withUserConfiguration(DualRunDataSourceSafetyConfiguration.class)
                .withPropertyValues("sentinel.feed.store.enabled=true", "sentinel.feed.dual-run.enabled=true",
                        "sentinel.feed.dual-run.store-schema=sentinel_dual",
                        "sentinel.feed.dual-run.normal-store-schema=public")
                .withBean(DataSource.class, () -> mock(DataSource.class))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("Hikari datasource configured");
                });
        for (String property : new String[] {"test.database-product=Oracle", "test.selected-schema=public"}) {
            runner.withPropertyValues(property).run(context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure()).hasStackTraceContaining("existing PostgreSQL schema");
            });
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DataSourceConfiguration {
        @Bean
        HikariDataSource dataSource(org.springframework.core.env.Environment environment) throws SQLException {
            var source = mock(HikariDataSource.class);
            Connection connection = mock(Connection.class);
            DatabaseMetaData metadata = mock(DatabaseMetaData.class);
            Statement statement = mock(Statement.class);
            ResultSet result = mock(ResultSet.class);
            when(source.getSchema()).thenReturn("sentinel_dual");
            when(source.getConnectionInitSql()).thenReturn(environment.getProperty("test.connection-init-sql"));
            when(source.getConnection()).thenReturn(connection);
            when(connection.getSchema()).thenReturn(environment.getProperty("test.selected-schema", "sentinel_dual"));
            when(connection.getMetaData()).thenReturn(metadata);
            when(connection.createStatement()).thenReturn(statement);
            when(statement.executeQuery("SHOW search_path")).thenReturn(result);
            when(result.next()).thenReturn(true);
            when(result.getString(1)).thenReturn(environment.getProperty("test.search-path", "sentinel_dual"));
            when(metadata.getDatabaseProductName()).thenReturn(environment.getProperty("test.database-product", "PostgreSQL"));
            return source;
        }
    }
}
