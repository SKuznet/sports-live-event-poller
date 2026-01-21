package com.example.sports.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.sports.model.KafkaMessage;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest
class KafkaPublisherIntegrationTest {

    private static final String TOPIC = "test-events-" + UUID.randomUUID();

    @Container
    static final RedpandaContainer KAFKA = new RedpandaContainer(
            DockerImageName.parse("docker.redpanda.com/redpandadata/redpanda:v24.2.12")
    )
            .withEnv("HTTP_PROXY", "")
            .withEnv("HTTPS_PROXY", "")
            .withEnv("http_proxy", "")
            .withEnv("https_proxy", "")
            .withEnv("NO_PROXY", "*");

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.producer.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("app.kafka.topic", () -> TOPIC);
        registry.add("app.kafka.enabled", () -> "true");
    }

    @Autowired
    private KafkaPublisher kafkaPublisher;

    @Autowired
    private DefaultKafkaProducerFactory<?, ?> producerFactory;

    @Test
    void publishWithRetry_sendsMessageThatCanBeConsumedFromKafka() throws Exception {
        createTopic(TOPIC);

        Object configuredBootstrap = producerFactory.getConfigurationProperties()
                .get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);

        assertThat(configuredBootstrap)
                .as("ProducerFactory should use container bootstrap, not application.yml localhost default")
                .isIn(
                        KAFKA.getBootstrapServers(),
                        List.of(KAFKA.getBootstrapServers())
                );

        String eventId = "event-" + UUID.randomUUID();
        KafkaMessage payload = new KafkaMessage(eventId, "1-0", "2026-01-21T00:00:00Z");

        kafkaPublisher.publishWithRetry(eventId, payload);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            consumer.subscribe(List.of(TOPIC));

            ConsumerRecord<String, String> record = pollForSingleRecord(consumer, Duration.ofSeconds(5));
            assertThat(record.key()).isEqualTo(eventId);
            assertThat(record.value())
                    .contains("\"eventId\":\"" + eventId + "\"")
                    .contains("\"currentScore\":\"1-0\"")
                    .contains("\"publishedAt\":\"2026-01-21T00:00:00Z\"");
        }
    }

    private static void createTopic(String topic) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                    .all()
                    .get(10, TimeUnit.SECONDS);
        }
    }

    private static Map<String, Object> consumerProps() {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    }

    private static ConsumerRecord<String, String> pollForSingleRecord(
            KafkaConsumer<String, String> consumer,
            Duration timeout) {

        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> record : records) {
                return record;
            }
        }
        throw new AssertionError("No Kafka record consumed from topic within " + timeout);
    }
}
