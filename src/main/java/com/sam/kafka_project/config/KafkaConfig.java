package com.sam.kafka_project.config;

import com.sam.kafka_project.enteties.Order;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import org.springframework.util.backoff.FixedBackOff;


import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Configuration
@EnableKafka
public class KafkaConfig {

    @Bean
    public NewTopic newOrderTopic() {
        return TopicBuilder.name("new_order")
                .partitions(1)          // 3 партиции
                .replicas(1)            // 1 реплика (для продакшена 2-3)
                .build();
    }

    @Bean
    public NewTopic completedOrderTopic() {
        return TopicBuilder.name("completed_order")
                .partitions(1)
                .replicas(1)
                .build();
    }

    // Конфигурация для продюсера
    @Bean
    public ProducerFactory<String, Order> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        configProps.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        configProps.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 500);
        // Важные настройки для многопоточности
        configProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 3); // параллельных запросов
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 20); // ждем 20мс для батчинга
        //configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy"); // сжатие

        return new DefaultKafkaProducerFactory<>(configProps,
                new StringSerializer(),
                new JacksonJsonSerializer<>());
    }


    @Bean
    public KafkaTemplate<String, Order> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    // Конфигурация для консьюмера
//    @Bean
//    public ConsumerFactory<String, String> consumerFactory() {
//        Map<String, Object> configProps = new HashMap<>();
//        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
//        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group-id");
//        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
//        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
//        return new DefaultKafkaConsumerFactory<>(configProps);
//    }
    @Bean
    public ConsumerFactory<String, Order> consumerFactoryWithJson() {
        Map<String, Object> configProps = new HashMap<>();

        // === ОБЯЗАТЕЛЬНЫЕ ===
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group-id-complete");
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);

        // === НАСТРОЙКИ ДЛЯ CONSUMER (правильные) ===

        configProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Что делать, если нет сохраненного смещения (offset):
        // "earliest" - читать с самого начала топика
        // "latest" - читать только новые сообщения
        // "none" - ошибка, если нет смещения

        configProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Автоматически ли подтверждать прочитанные сообщения
        // false - ручной контроль (рекомендуется для надежности)
        // true - автоматически (может потерять сообщения при сбое)

        configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        // Максимальное количество сообщений, получаемых за один вызов poll()
        // Чем больше, тем выше пропускная способность, но больше задержка

        configProps.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024);
        // Минимальный объем данных (в байтах), который Consumer хочет получить
        // Kafka будет ждать, пока накопится хотя бы 1KB данных

        configProps.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
        // Максимальное время ожидания данных (мс), если FETCH_MIN_BYTES не достигнут
        // 500ms - ждать не более полсекунды, затем вернуть то, что есть

        // === НАСТРОЙКИ БЕЗОПАСНОСТИ ДЛЯ JSON ===
        configProps.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "com.sam.kafka_project.enteties");
        // Разрешенные пакеты для десериализации JSON
        // Без этого Jackson не будет десериализовать объекты из неизвестных пакетов
        // "*" - разрешить все (менее безопасно)

        return new DefaultKafkaConsumerFactory<>(
                configProps,
                new StringDeserializer(),
                new JacksonJsonDeserializer<>(Order.class)
        );
    }


    @Bean
    public DefaultKafkaConsumerFactory<String, Order> consumerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group-id-new");
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        //configProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 3); // параллельных запросов
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 20); // ждем 20мс для батчинга

        return new DefaultKafkaConsumerFactory<>(
                configProps, new StringDeserializer(),
                new JacksonJsonDeserializer<>(Order.class));
    }


    @Bean(name = "json")
    public ConcurrentKafkaListenerContainerFactory<String, Order> kafkaListenerContainerFactoryWithJson() {
        ConcurrentKafkaListenerContainerFactory<String, Order> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactoryWithJson());
        // Настройка повторных попыток
        factory.setCommonErrorHandler(new DefaultErrorHandler(
                new FixedBackOff(5000L, 3) // 3 попытки с интервалом 5 секунд
        ));
        return factory;
    }

    @Bean(name = "without_json")
    public ConcurrentKafkaListenerContainerFactory<String, Order> kafkaListenerContainerFactoryWithout() {
        ConcurrentKafkaListenerContainerFactory<String, Order> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        // Настройка повторных попыток
        factory.setCommonErrorHandler(new DefaultErrorHandler(
                new FixedBackOff(5000L, 3) // 3 попытки с интервалом 5 секунд
        ));
        return factory;
    }
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Order> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Order> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        return factory;
    }

//    @Bean
//    public RetryTopicConfiguration completedOrderRetryTopic(KafkaTemplate<String, Order> template) {
//        return RetryTopicConfigurationBuilder
//                .newInstance()
//                .maxAttempts(6)
//                .exponentialBackoff(1000, 2.0)
//                // Указываем другой бин и метод для completed_order
//                .dltHandlerMethod("completedOrderDltHandler", "handle")
//                .create(template);
//    }





//    @Bean
//    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
//            ConsumerFactory<String, Order> consumerFactory) {
//
//        ConcurrentKafkaListenerContainerFactory<String, Order> factory =
//                new ConcurrentKafkaListenerContainerFactory<>();
//        factory.setConsumerFactory(consumerFactory);
//        factory.setConcurrency(5);
//        factory.setCommonErrorHandler(new DefaultErrorHandler());
//
//        // Опционально: таймаут
//        factory.getContainerProperties().setPollTimeout(5000);
//
//        // Кастомный ExecutorService для управления потоками
//
//
//        return factory;
//    }
}
