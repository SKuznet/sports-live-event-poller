package com.example.sports.mock;

import com.example.sports.model.ExternalEventResponse;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Profile("mock-external")
@RestController
@RequestMapping("/api/events")
public class MockExternalSportsApiController {

    private final ConcurrentHashMap<String, AtomicInteger> counters = new ConcurrentHashMap<>();

    @GetMapping("/{eventId}/live")
    public ExternalEventResponse live(@PathVariable String eventId) {
        int sequence = counters.computeIfAbsent(eventId, ignored -> new AtomicInteger(0)).incrementAndGet();
        String score = sequence + ":0";
        return new ExternalEventResponse(eventId, score);
    }
}

