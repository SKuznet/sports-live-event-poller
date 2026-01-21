package com.example.sports.service;

import com.example.sports.client.ExternalSportsApiClient;
import com.example.sports.kafka.EventPublisher;
import com.example.sports.model.ExternalEventResponse;
import com.example.sports.model.KafkaMessage;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PollingJobTest {

    @Test
    void run_happyPath_callsExternalAndPublishes() {
        ExternalSportsApiClient client = mock(ExternalSportsApiClient.class);
        EventPublisher publisher = mock(EventPublisher.class);
        when(client.fetchLiveEvent("E1")).thenReturn(new ExternalEventResponse("E1", "1:0"));

        PollingJob job = new PollingJob("E1", client, publisher);

        assertDoesNotThrow(job::run);

        ArgumentCaptor<KafkaMessage> messageCaptor = ArgumentCaptor.forClass(KafkaMessage.class);
        verify(publisher).publishWithRetry(eq("E1"), messageCaptor.capture());
        KafkaMessage message = messageCaptor.getValue();
        assertThat(message.getEventId()).isEqualTo("E1");
        assertThat(message.getCurrentScore()).isEqualTo("1:0");
        assertThat(message.getPublishedAt()).isNotBlank();
        verify(client).fetchLiveEvent("E1");
    }

    @Test
    void run_externalFailure_isHandled_andPublishNotCalled() {
        ExternalSportsApiClient client = mock(ExternalSportsApiClient.class);
        EventPublisher publisher = mock(EventPublisher.class);
        when(client.fetchLiveEvent("E1")).thenThrow(new RuntimeException("boom"));

        PollingJob job = new PollingJob("E1", client, publisher);

        assertDoesNotThrow(job::run);
        verify(publisher, never()).publishWithRetry(any(), any());
    }

    @Test
    void run_publishFailure_isHandled_noCrash() {
        ExternalSportsApiClient client = mock(ExternalSportsApiClient.class);
        EventPublisher publisher = mock(EventPublisher.class);
        when(client.fetchLiveEvent("E1")).thenReturn(new ExternalEventResponse("E1", "2:0"));
        doThrow(new RuntimeException("publish failed")).when(publisher).publishWithRetry(eq("E1"), any(KafkaMessage.class));

        PollingJob job = new PollingJob("E1", client, publisher);

        assertDoesNotThrow(job::run);
        verify(client).fetchLiveEvent("E1");
        verify(publisher).publishWithRetry(eq("E1"), any(KafkaMessage.class));
    }
}
