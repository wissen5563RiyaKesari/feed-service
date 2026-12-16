package com.meridian.sentinel.feed.config;

import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.contract.ContractAdapter;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class ContractConfiguration {
    @Bean
    ContractAdapter contractAdapter() {
        ContractOptions options = ContractOptions.builder().build();
        return new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
    }
}
