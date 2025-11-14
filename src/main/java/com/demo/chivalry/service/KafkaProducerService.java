package com.demo.chivalry.service;

import com.demo.chivalry.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * A simple producer service used for manually generating test messages
 * and sending them to the 'transactions' topic.
 */
@Service
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);
    private static final String TOPIC_NAME = "transactions";
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public KafkaProducerService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Sends a valid Transaction object to the Kafka topic.
     */
    public void sendValidTransaction() {
        Transaction transaction = new Transaction(
                UUID.randomUUID().toString(),
                "ACC-" + (int)(Math.random() * 1000),
                BigDecimal.valueOf(Math.random() * 1000).setScale(2, BigDecimal.ROUND_HALF_UP),
                Instant.now()
        );
        String key = transaction.getId();

        kafkaTemplate.send(TOPIC_NAME, key, transaction)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        log.info("Producer SENT VALID message. Key: {}, Partition: {}, Offset: {}",
                                key, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                    } else {
                        log.error("Producer FAILED to send message: {}", ex.getMessage());
                    }
                });
    }

    /**
     * Sends an intentionally INVALID, corrupted JSON string to the Kafka topic.
     * This tests the consumer's ErrorHandlingDeserializer.
     * * NOTE: We must cast the KafkaTemplate to send a String value, bypassing the JsonSerializer.
     */
    @SuppressWarnings("unchecked")
    public void sendCorruptedMessage() {
        String corruptedJson = "{\"id\": \"CORRUPT-123\", \"accountId\": \"Test\", \"amount\": \"not-a-number\"}";
        String key = "corrupt-key-" + UUID.randomUUID().toString().substring(0, 4);

        ((KafkaTemplate<String, String>) (Object) kafkaTemplate).send(TOPIC_NAME, key, corruptedJson)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        log.warn("Producer SENT CORRUPTED message. Key: {}, Partition: {}, Offset: {}",
                                key, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                    } else {
                        log.error("Producer FAILED to send corrupted message: {}", ex.getMessage());
                    }
                });
    }
}