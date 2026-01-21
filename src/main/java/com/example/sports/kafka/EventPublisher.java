package com.example.sports.kafka;

import com.example.sports.model.KafkaMessage;

public interface EventPublisher {
    void publishWithRetry(String eventId, KafkaMessage message);
}
