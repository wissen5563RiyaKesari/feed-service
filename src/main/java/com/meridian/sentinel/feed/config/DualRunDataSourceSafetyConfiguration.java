package com.meridian.sentinel.feed.config;

import java.sql.SQLException;

import javax.sql.DataSource;

import com.meridian.sentinel.store.schema.SchemaContext;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = {"sentinel.feed.store.enabled", "sentinel.feed.dual-run.enabled"}, havingValue = "true")
public class DualRunDataSourceSafetyConfiguration {
    @Bean
    static BeanPostProcessor dualRunDataSourceSafety(Environment environment) {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
                if (!(bean instanceof DataSource dataSource)) {
                    return bean;
                }
                String dual = environment.getProperty("sentinel.feed.dual-run.store-schema");
                String normal = environment.getProperty("sentinel.feed.dual-run.normal-store-schema");
                try {
                    SchemaContext.validateSchema(dual);
                    SchemaContext.validateSchema(normal);
                } catch (IllegalArgumentException exception) {
                    throw new BeanCreationException(beanName,
                            "Dual run requires valid store-schema and explicit normal-store-schema.", exception);
                }
                if (dual.equalsIgnoreCase(normal)) {
                    throw new BeanCreationException(beanName, "Dual and normal store schemas must differ.");
                }
                if (!(dataSource instanceof HikariDataSource hikari) || !dual.equals(hikari.getSchema())) {
                    throw new BeanCreationException(beanName,
                            "Dual run requires a Hikari datasource configured with the dual store schema.");
                }
                if (hikari.getConnectionInitSql() != null && !hikari.getConnectionInitSql().isBlank()) {
                    throw new BeanCreationException(beanName,
                            "Dual run does not permit Hikari connection-init-sql.");
                }
                String liquibaseDefault = environment.getProperty("spring.liquibase.default-schema", dual);
                String liquibaseSchema = environment.getProperty("spring.liquibase.liquibase-schema", dual);
                if (!dual.equals(liquibaseDefault) || !dual.equals(liquibaseSchema)) {
                    throw new BeanCreationException(beanName,
                            "Dual-run Liquibase schemas must match the dual store schema.");
                }
                for (String property : new String[] {
                        "spring.liquibase.url", "spring.liquibase.user", "spring.liquibase.password"}) {
                    String value = environment.getProperty(property);
                    if (value != null && !value.isBlank()) {
                        throw new BeanCreationException(beanName,
                                "Dual-run Liquibase must use the guarded datasource, not separate connection settings.");
                    }
                }
                try (var connection = hikari.getConnection()) {
                    if (!"PostgreSQL".equals(connection.getMetaData().getDatabaseProductName())
                            || !dual.equals(connection.getSchema())) {
                        throw new BeanCreationException(beanName,
                                "Dual run requires an existing PostgreSQL schema selected on the Hikari connection.");
                    }
                    try (var statement = connection.createStatement();
                            var result = statement.executeQuery("SHOW search_path")) {
                        if (!result.next() || !(dual.equals(result.getString(1))
                                || ("\"" + dual + "\"").equals(result.getString(1)))) {
                            throw new BeanCreationException(beanName,
                                    "Dual-run PostgreSQL search_path must contain only the dual schema.");
                        }
                    }
                } catch (SQLException exception) {
                    throw new BeanCreationException(beanName, "Cannot verify the dual-run datasource schema.", exception);
                }
                return bean;
            }
        };
    }
}
