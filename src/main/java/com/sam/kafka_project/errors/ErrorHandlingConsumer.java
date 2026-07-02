package com.sam.kafka_project.errors;

import com.sam.kafka_project.enteties.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class ErrorHandlingConsumer {
    @KafkaListener(topics = "my-topic", groupId = "my-group")
            //,   errorHandler = "consumerMessageError")
    public void consumerMessageError(String message, Order order) {
        log.error("Processing message: " + message+ "with order" + order.toString());
        if (message.contains("error")) {
            throw new RuntimeException("Error occurred while processing message: " + message);
        }
    }
}
