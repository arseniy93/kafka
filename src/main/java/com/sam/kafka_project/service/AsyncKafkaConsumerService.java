package com.sam.kafka_project.service;

import com.sam.kafka_project.enteties.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.jetbrains.annotations.NotNull;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Date;

@Component
@Slf4j
public class AsyncKafkaConsumerService {

    @RetryableTopic(attempts = "4", backOff = @BackOff(delay = 1000, multiplier = 2.0))
    @KafkaListener(topics = "new_order"
            , groupId = "my-group-id-new"
            , concurrency = "2")
    //, errorHandler = "consumerMessageError")
    public void processMessage(ConsumerRecord<String, Order> consumerRecord) {
        var key = consumerRecord.key();
        var order = consumerRecord.value();
        var topic = consumerRecord.topic();
        var time = consumerRecord.timestamp();
        var offset = consumerRecord.offset();
        var partition = consumerRecord.partition();
        log.info("Received message: topic={}, partition={}, offset={}, key={}, timestamp={}, order={}",
                topic, partition, offset, key, new Date(time), order);
        try {
            order.setStatus(Order.OrderStatus.PROCESSING);
            log.warn(order.toString() + " is" + order.getStatus());
        } catch (Exception e) {
            log.error(e.getMessage());
            order.setStatus(Order.OrderStatus.CANCELLED);
            log.info(order.toString() + " is" + order.getStatus());
        }
    }

    //    @KafkaListener(topics = "completed_order"
//            , groupId = "my-group-id-complete"
//            , concurrency = "3")
//    //, errorHandler = "consumerMessageError")
//    public void completeMessage(@Payload @NotNull Order order,
//                                @Header(KafkaHeaders.RECEIVED_KEY) String key) {
//        log.info("Received message: " + key + "with completed order:" + order.toString());
//        // Имитируем долгую обработку
//        try {
//            order.setStatus(Order.OrderStatus.COMPLETED);
//            log.info(order.toString() + " is" + order.getStatus());
//        } catch (Exception e) {
//            order.setStatus(Order.OrderStatus.CANCELLED);
//            log.error(e.getMessage());
//            log.warn(order.toString() + " is" + order.getStatus());
//        }
//    }
    @RetryableTopic(attempts = "6", backOff = @BackOff(delay = 1000, multiplier = 2.0))
    @KafkaListener(topics = "completed_order"
            , groupId = "my-group-id-complete"
            , concurrency = "3")
    public void completeMessageWithOffset(ConsumerRecord<String, Order> consumerRecord) {
        var order = consumerRecord.value();
        log.info(consumerRecord.toString());
        // Имитируем долгую обработку
        if (order.getProduct() == null || order.getProduct().isEmpty()) {
            order.setStatus(Order.OrderStatus.CANCELLED);
            log.warn(order.toString() + " is" + order.getStatus());
            throw new IllegalStateException("Product name is required");
        }
            order.setStatus(Order.OrderStatus.COMPLETED);
            log.info(order.toString() + " is" + order.getStatus() + "from");
    }

    @DltHandler
    public void handleDltNewMessage(ConsumerRecord<String, Order> consumerRecord) {
       log.info("Сообщение попало в DLT: " + consumerRecord.toString());
        // Здесь можно: сохранить в БД, отправить уведомление админу, положить в отдельную папку и т.д.
    }
}
