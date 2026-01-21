package com.example.sports.service;

import com.example.sports.client.ExternalSportsApiClient;
import com.example.sports.config.AppProperties;
import com.example.sports.kafka.EventPublisher;
import com.example.sports.model.EventState;
import com.example.sports.model.EventStatusRequest;
import com.example.sports.model.EventStatusResponse;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.Trigger;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Delayed;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class EventLifecycleServiceTest {

    @Test
    void updateStatus_live_schedulesJob_andNotLive_cancelsJob_andRepeatedLive_isIdempotent() {
        RecordingTaskScheduler scheduler = new RecordingTaskScheduler();
        ExternalSportsApiClient externalSportsApiClient = mock(ExternalSportsApiClient.class);
        EventPublisher eventPublisher = mock(EventPublisher.class);

        AppProperties props = new AppProperties();
        props.getPolling().setIntervalMs(250);

        EventLifecycleService service = new EventLifecycleService(scheduler, externalSportsApiClient, eventPublisher, props);

        EventStatusResponse first = service.updateStatus(new EventStatusRequest("E1", EventState.LIVE));
        assertThat(first.isJobScheduled()).isTrue();
        assertThat(scheduler.scheduled.size()).isEqualTo(1);
        assertThat(scheduler.scheduled.getFirst().interval).isEqualTo(Duration.ofMillis(250));

        EventStatusResponse second = service.updateStatus(new EventStatusRequest("E1", EventState.LIVE));
        assertThat(second.isJobScheduled()).isTrue();
        assertThat(scheduler.scheduled.size()).isEqualTo(1);
        assertThat(scheduler.scheduled.getFirst().future.isCancelled()).isFalse();

        EventStatusResponse third = service.updateStatus(new EventStatusRequest("E1", EventState.NOT_LIVE));
        assertThat(third.isJobScheduled()).isFalse();
        assertThat(scheduler.scheduled.getFirst().future.cancelCalls).isEqualTo(1);

        EventStatusResponse fourth = service.updateStatus(new EventStatusRequest("E1", EventState.NOT_LIVE));
        assertThat(fourth.isJobScheduled()).isFalse();
        assertThat(scheduler.scheduled.getFirst().future.cancelCalls).isEqualTo(1);
    }

    static final class RecordingTaskScheduler implements TaskScheduler {
        final List<ScheduledCall> scheduled = new ArrayList<>();

        @Override
        public @NotNull ScheduledFuture<?> scheduleAtFixedRate(@NotNull Runnable task, @NotNull Duration period) {
            Objects.requireNonNull(task, "task");
            Objects.requireNonNull(period, "period");
            CancelAwareScheduledFuture future = new CancelAwareScheduledFuture();
            scheduled.add(new ScheduledCall(task, period, future));
            return future;
        }

        @Override
        public ScheduledFuture<?> schedule(@NotNull Runnable task, @NotNull Trigger trigger) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull ScheduledFuture<?> schedule(@NotNull Runnable task, @NotNull Instant startTime) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull ScheduledFuture<?> schedule(@NotNull Runnable task, @NotNull Date startTime) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull ScheduledFuture<?> scheduleAtFixedRate(@NotNull Runnable task, @NotNull Instant startTime,
                                                               @NotNull Duration period) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull ScheduledFuture<?> scheduleAtFixedRate(@NotNull Runnable task, @NotNull Date startTime, long period) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull ScheduledFuture<?> scheduleAtFixedRate(@NotNull Runnable task, long period) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull ScheduledFuture<?> scheduleWithFixedDelay(@NotNull Runnable task, @NotNull Instant startTime, @NotNull Duration delay) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull ScheduledFuture<?> scheduleWithFixedDelay(@NotNull Runnable task, @NotNull Date startTime, long delay) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull ScheduledFuture<?> scheduleWithFixedDelay(@NotNull Runnable task, @NotNull Duration delay) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(@NotNull Runnable task, long delay) {
            throw new UnsupportedOperationException();
        }
    }

    record ScheduledCall(Runnable task, Duration interval, CancelAwareScheduledFuture future) {
    }

    static final class CancelAwareScheduledFuture implements ScheduledFuture<Object> {
        int cancelCalls = 0;
        boolean cancelled = false;

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            cancelCalls++;
            cancelled = true;
            return true;
        }

        @Override
        public boolean isCancelled() {
            return cancelled;
        }

        @Override
        public boolean isDone() {
            return cancelled;
        }

        @Override
        public Object get() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Object get(long timeout, @NotNull TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getDelay(@NotNull TimeUnit unit) {
            return 0;
        }

        @Override
        public int compareTo(@NotNull Delayed delayed) {
            return 0;
        }
    }
}
