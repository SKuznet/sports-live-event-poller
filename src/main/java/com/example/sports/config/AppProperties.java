package com.example.sports.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "app")
public class AppProperties {

    @Valid
    private ExternalApi externalApi = new ExternalApi();

    @Valid
    private Kafka kafka = new Kafka();

    @Valid
    private Polling polling = new Polling();

    @Getter
    @Setter
    public static class ExternalApi {
        @NotBlank
        private String baseUrl;
    }

    @Getter
    @Setter
    public static class Kafka {
        private boolean enabled = true;

        @NotBlank
        private String topic;
    }

    @Getter
    @Setter
    public static class Polling {
        @Min(100)
        private long intervalMs = 10_000;
    }
}
