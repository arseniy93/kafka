package com.sam.kafka_project.service;

import com.sam.kafka_project.enteties.Order;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.jetbrains.annotations.NotNull;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerService {



    private final KafkaTemplate<String, Order> kafkaTemplate;

    public void sendMessageWithNewOrCompleteOrder(String key, Integer partition, @NotNull Order order) {
        // Выбираем топик по статусу заказа
        String topic = order.getStatus() == Order.OrderStatus.NEW ? "new_order" : "completed_order";
        Long timestamp = System.currentTimeMillis();

        // Создаем ProducerRecord с timestamp
        ProducerRecord<String, Order> record = new ProducerRecord<>(
                topic,           // топик
                partition,       // партиция (может быть null)
                timestamp,       // timestamp в миллисекундах
                key,            // ключ
                order           // значение (Order объект)
        );
        kafkaTemplate.send(record)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        RecordMetadata metadata = result.getRecordMetadata();
                        log.info("Отправлено в топик: {}, партиция: {}, оффсет: {}",
                                topic, metadata.partition(), metadata.offset());
                        log.info("Ключ: {}, заказ: {}", key, order);
                    } else {
                        log.error("Ошибка отправки: {}", ex.getMessage());
                        // Важно: здесь можно добавить логику восстановления:
                        //   - Сохранить неудачные сообщения в БД для повторной отправки
                        //   - Отправить в Dead Letter Queue
                        //   - Уведомить администратора
                        //   - Увеличить счетчик ошибок
                    }
                });
    }

}
