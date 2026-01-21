package com.example.sports.service;

import com.example.sports.client.ExternalSportsApiClient;
import com.example.sports.kafka.EventPublisher;
import com.example.sports.model.ExternalEventResponse;
import com.example.sports.model.KafkaMessage;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PollingJob implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(PollingJob.class);

    private final String eventId;
    private final ExternalSportsApiClient externalSportsApiClient;
    private final EventPublisher eventPublisher;

    public PollingJob(String eventId, ExternalSportsApiClient externalSportsApiClient, EventPublisher eventPublisher) {
        this.eventId = eventId;
        this.externalSportsApiClient = externalSportsApiClient;
        this.eventPublisher = eventPublisher;
    }

    @Override
    public void run() {
        try {
            ExternalEventResponse external = externalSportsApiClient.fetchLiveEvent(eventId);
            log.info("Polled external API eventId={} currentScore={}", eventId, external.getCurrentScore());

            KafkaMessage message = new KafkaMessage(
                    external.getEventId() != null ? external.getEventId() : eventId,
                    external.getCurrentScore(),
                    Instant.now().toString()
            );
            eventPublisher.publishWithRetry(eventId, message);
        } catch (Exception ex) {
            log.warn("Polling tick failed eventId={}", eventId, ex);
        }
    }
}
