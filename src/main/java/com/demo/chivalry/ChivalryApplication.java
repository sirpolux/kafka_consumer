package com.demo.chivalry;

import com.demo.chivalry.service.KafkaProducerService;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SpringBootApplication
public class ChivalryApplication {
	private static final Logger log = LoggerFactory.getLogger(ChivalryApplication.class);


	public static void main(String[] args) {
		SpringApplication.run(ChivalryApplication.class, args);
	}

	/**
	 * This bean is executed once, immediately after the application context is loaded.
	 * It allows us to send test messages to Kafka to verify the consumer's behavior.
	 */
	@Bean
	public CommandLineRunner runProducerTests(KafkaProducerService producerService) {
		return args -> {
			log.info("--- Starting Producer Test Sequence ---");

			// 1. Send a valid transaction message
			producerService.sendValidTransaction();
			log.info("Test 1: Sent a VALID transaction.");

			Thread.sleep(1000);

			// 2. Send an intentionally corrupted message
			producerService.sendCorruptedMessage();
			log.warn("Test 2: Sent an INTENTIONALLY CORRUPTED message.");
			log.warn("Expected Consumer Behavior: This message should generate a 'DESERIALIZATION ERROR' log.");

			Thread.sleep(1000);

			// 3. Send another valid transaction message
			producerService.sendValidTransaction();
			log.info("Test 3: Sent a second VALID transaction.");

			log.info("--- Producer Test Sequence Complete ---");
		};
	}
}
