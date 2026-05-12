package com.example.pharmacy.service;

import com.example.pharmacy.event.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    private static final String TOPIC = "medicine-stock-events";

    public void sendOrderEvent(String medicineId, Integer quantity) {

        String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8);

        OrderEvent event = OrderEvent.builder()
                .orderId(orderId)
                .medicineId(medicineId)
                .quantity(quantity)
                .timestamp(LocalDateTime.now())
                .build();

        // Sử dụng medicineId làm Key → Đảm bảo cùng medicineId vào cùng 1 Partition
        CompletableFuture<SendResult<String, OrderEvent>> future =
                kafkaTemplate.send(TOPIC, medicineId, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Gửi event thất bại: {}", ex.getMessage());
            } else {
                log.info("✅ Gửi OrderEvent thành công! Topic: {}, Partition: {}, Offset: {}, Key: {}",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(),
                        result.getProducerRecord().key());
            }
        });
    }
}