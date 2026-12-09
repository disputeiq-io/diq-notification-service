package io.disputeiq.notification.infrastructure;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;

/** Enables Spring Kafka listener infrastructure only when {@code diq.kafka.enabled=true}. */
@Configuration
@EnableKafka
@ConditionalOnProperty(name = "diq.kafka.enabled", havingValue = "true")
public class KafkaConsumerConfig {}
