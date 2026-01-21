package com.example.sports.kafka;

import com.example.sports.config.AppProperties;
import com.example.sports.model.KafkaMessage;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaPublisherTest {

    @AfterEach
    void clearInterruptFlag() {
        Thread.interrupted();
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishWithRetry_retriesOnTimeout_withoutSleeping_whenThreadIsInterrupted() throws Exception {
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        AppProperties props = new AppProperties();
        props.getKafka().setTopic("events.live.updates");

        CompletableFuture<SendResult<String, Object>> future = mock(CompletableFuture.class);
        when(future.get(eq(10L), eq(java.util.concurrent.TimeUnit.SECONDS))).thenThrow(new TimeoutException("t"));
        when(kafkaTemplate.send(eq("events.live.updates"), eq("E1"), any())).thenReturn(future);

        KafkaPublisher publisher = new KafkaPublisher(kafkaTemplate, props);
        Thread.currentThread().interrupt();

        assertThatThrownBy(() -> publisher.publishWithRetry("E1", new KafkaMessage("E1", "1:0", "t")))
                .isInstanceOf(RuntimeException.class);

        verify(kafkaTemplate, times(4))
                .send(eq("events.live.updates"), eq("E1"), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishWithRetry_doesNotRetry_onUnknownTopicOrPartition() throws Exception {
        KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
        AppProperties props = new AppProperties();
        props.getKafka().setTopic("events.live.updates");

        CompletableFuture<SendResult<String, Object>> future = mock(CompletableFuture.class);
        when(future.get(eq(10L), eq(java.util.concurrent.TimeUnit.SECONDS)))
                .thenThrow(new ExecutionException(new UnknownTopicOrPartitionException("missing")));
        when(kafkaTemplate.send(eq("events.live.updates"), eq("E1"), any())).thenReturn(future);

        KafkaPublisher publisher = new KafkaPublisher(kafkaTemplate, props);

        assertThatThrownBy(() -> publisher.publishWithRetry("E1", new KafkaMessage("E1", "1:0", "t")))
                .isInstanceOf(RuntimeException.class);

        verify(kafkaTemplate, times(1)).send(eq("events.live.updates"), eq("E1"), any());
    }
}
