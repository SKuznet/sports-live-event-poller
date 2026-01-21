package com.example.sports.kafka;

import com.example.sports.config.AppProperties;
import com.example.sports.model.KafkaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "false")
public class NoopEventPublisher implements EventPublisher {
    private static final Logger log = LoggerFactory.getLogger(NoopEventPublisher.class);

    private final AppProperties props;

    public NoopEventPublisher(AppProperties props) {
        this.props = props;
    }

    @Override
    public void publishWithRetry(String eventId, KafkaMessage message) {
        log.info(
                "Kafka publishing disabled (app.kafka.enabled=false). Skipping publish; topic={} key={} payload={} ",
                props.getKafka().getTopic(),
                eventId,
                message
        );
    }
}
