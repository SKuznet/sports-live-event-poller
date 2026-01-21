package com.example.sports.service;

import com.example.sports.client.ExternalSportsApiClient;
import com.example.sports.config.AppProperties;
import com.example.sports.kafka.EventPublisher;
import com.example.sports.model.EventState;
import com.example.sports.model.EventStatusRequest;
import com.example.sports.model.EventStatusResponse;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class EventLifecycleService {
    private static final Logger log = LoggerFactory.getLogger(EventLifecycleService.class);

    private final ConcurrentHashMap<String, EventState> stateStore = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ScheduledFuture<?>> jobs = new ConcurrentHashMap<>();

    private final TaskScheduler taskScheduler;
    private final ExternalSportsApiClient externalSportsApiClient;
    private final EventPublisher eventPublisher;
    private final AppProperties props;

    public EventStatusResponse updateStatus(EventStatusRequest request) {
        String eventId = request.getEventId();
        EventState newState = request.getStatus();

        EventState previous = stateStore.put(eventId, newState);
        if (previous != newState) {
            log.info("Event status changed eventId={} {} -> {}", eventId, previous, newState);
        }

        if (newState == EventState.LIVE) {
            startJobIfAbsent(eventId);
        } else {
            stopJobIfPresent(eventId);
        }

        return new EventStatusResponse(eventId, newState, jobs.containsKey(eventId));
    }

    private void startJobIfAbsent(String eventId) {
        jobs.compute(eventId, (id, existing) -> {
            if (existing != null && !existing.isCancelled()) {
                return existing;
            }

            Duration interval = Duration.ofMillis(props.getPolling().getIntervalMs());
            PollingJob job = new PollingJob(id, externalSportsApiClient, eventPublisher);
            ScheduledFuture<?> future = taskScheduler.scheduleAtFixedRate(job, interval);
            log.info("Started polling job eventId={} intervalMs={}", id, props.getPolling().getIntervalMs());
            return future;
        });
    }

    private void stopJobIfPresent(String eventId) {
        ScheduledFuture<?> future = jobs.remove(eventId);
        if (future == null) {
            return;
        }
        future.cancel(false);
        log.info("Stopped polling job eventId={}", eventId);
    }
}
