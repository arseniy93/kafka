package com.sam.kafka_project.controller;

import com.sam.kafka_project.enteties.Order;
import com.sam.kafka_project.service.KafkaProducerService;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/kafka")
@RequiredArgsConstructor
public class KafkaController {



    private final KafkaProducerService kafkaProducerService;




    @PostMapping("/send")
    public String sendOrder(@RequestParam("key") String key,
                            @RequestBody  Order order,
                            @RequestParam("partition") Integer partition) {
        kafkaProducerService.sendMessageWithNewOrCompleteOrder(key, partition,order);
        return "Заказ отправлен: " + key + " | " + order;
    }






}
