package com.pharmacy.consumer;

import com.pharmacy.event.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class NotificationConsumer {

    @KafkaListener(
            topics = "medicine-stock-events",
            groupId = "pharmacy-notification-group",   // Khác hoàn toàn với inventory group
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void sendNotification(OrderEvent event) {
        log.info("===========================================");
        log.info("📧 NHẬN SỰ KIỆN THÔNG BÁO - Notification Service");
        log.info("📦 Order ID     : {}", event.getOrderId());
        log.info("💊 Medicine ID  : {}", event.getMedicineId());
        log.info("📦 Số lượng     : {}", event.getQuantity());
        log.info("⏰ Thời gian    : {}", event.getTimestamp());
        log.info("✅ HÓA ĐƠN ĐÃ ĐƯỢC GỬI TỚI KHÁCH HÀNG!");
        log.info("===========================================");

        // TODO: Có thể mở rộng gửi email thật sau này
        simulateSendEmail(event);
    }

    private void simulateSendEmail(OrderEvent event) {
        log.info("📧 Đang gửi hóa đơn điện tử cho đơn hàng {} ...", event.getOrderId());
        // Giả lập thời gian gửi email
        try {
            Thread.sleep(300);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("✅ Gửi email thành công cho khách hàng! (Order: {})", event.getOrderId());
    }
}