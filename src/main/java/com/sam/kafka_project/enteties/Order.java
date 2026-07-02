package com.sam.kafka_project.enteties;

import lombok.Data;

@Data
public class Order {
    private String id;
    private String customerName;

    @Override
    public String toString() {
        return "Order{" +
                "id='" + id + '\'' +
                ", customerName='" + customerName + '\'' +
                ", product='" + product + '\'' +
                ", quantity=" + quantity +
                ", status=" + status +
                '}';
    }

    private String product;
    private int quantity;


    private OrderStatus status;

    public enum OrderStatus {
        NEW, PROCESSING, COMPLETED, CANCELLED
    }
}