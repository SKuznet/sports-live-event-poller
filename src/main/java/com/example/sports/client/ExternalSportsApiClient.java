package com.example.sports.client;

import com.example.sports.config.AppProperties;
import com.example.sports.model.ExternalEventResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

@Component
public class ExternalSportsApiClient {
    private static final Logger log = LoggerFactory.getLogger(ExternalSportsApiClient.class);

    private final WebClient webClient;

    public ExternalSportsApiClient(AppProperties props, WebClient.Builder builder) {
        this.webClient = builder
                .baseUrl(props.getExternalApi().getBaseUrl())
                .build();
    }

    public ExternalEventResponse fetchLiveEvent(String eventId) {
        ExternalEventResponse response = webClient
                .get()
                .uri("/{eventId}/live", eventId)
                .accept(MediaType.APPLICATION_JSON)
                .retrieve()
                .bodyToMono(ExternalEventResponse.class)
                .block();

        if (response == null) {
            log.warn("External API returned empty response for eventId={}", eventId);
            return new ExternalEventResponse(eventId, null);
        }
        return response;
    }
}
