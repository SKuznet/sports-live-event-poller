package com.example.sports.kafka;

import com.example.sports.config.AppProperties;
import com.example.sports.model.KafkaMessage;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaPublisher implements EventPublisher {
    private static final Logger log = LoggerFactory.getLogger(KafkaPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AppProperties props;

    public KafkaPublisher(KafkaTemplate<String, Object> kafkaTemplate, AppProperties props) {
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
    }

    @Override
    public void publishWithRetry(String eventId, KafkaMessage message) {
        long[] backoffsMs = {200L, 500L, 1000L};
        RuntimeException lastFailure = null;

        int maxAttempts = backoffsMs.length + 1;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                kafkaTemplate.send(props.getKafka().getTopic(), eventId, message)
                        .get(10, TimeUnit.SECONDS);

                log.info("Published Kafka message topic={} key={} payload={}",
                        props.getKafka().getTopic(), eventId, message);
                return;

            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while publishing to Kafka", ie);

            } catch (TimeoutException | ExecutionException | KafkaException ex) {
                lastFailure = new RuntimeException("Kafka publish failed", ex);

                boolean retriable = isRetriable(ex);
                boolean lastAttempt = attempt == maxAttempts;

                if (!retriable || lastAttempt) {
                    log.error("Failed to publish Kafka message after {} attempt(s); eventId={} topic={}",
                            attempt, eventId, props.getKafka().getTopic(), ex);
                    break;
                }

                log.warn("Transient Kafka publish failure (attempt {}/{}). Retrying; eventId={} topic={}",
                        attempt, maxAttempts, eventId, props.getKafka().getTopic(), ex);

                sleepQuietly(backoffsMs[attempt - 1]);
            }
        }

        throw lastFailure;
    }

    private static boolean isRetriable(Exception ex) {
        if (ex instanceof TimeoutException) {
            return true;
        }

        Throwable candidate = ex;
        if (ex instanceof ExecutionException ee && ee.getCause() != null) {
            candidate = ee.getCause();
        }
        if (ex instanceof KafkaException ke && ke.getCause() != null) {
            candidate = ke.getCause();
        }

        Throwable root = rootCause(candidate);
        if (root instanceof UnknownTopicOrPartitionException) {
            return false;
        }
        if (root instanceof RetriableException) {
            return true;
        }
        return root instanceof IOException;
    }

    private static Throwable rootCause(Throwable ex) {
        Throwable current = ex;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}
