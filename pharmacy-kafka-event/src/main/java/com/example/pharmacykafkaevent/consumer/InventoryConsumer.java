package com.pharmacy.consumer;

import com.pharmacy.entity.Medicine;
import com.pharmacy.event.OrderEvent;
import com.pharmacy.repository.MedicineRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryConsumer {

    private final MedicineRepository medicineRepository;

    @KafkaListener(
            topics = "medicine-stock-events",
            groupId = "pharmacy-inventory-group",
            containerFactory = "kafkaListenerContainerFactory"   // sẽ tạo sau nếu cần
    )
    @Transactional
    public void handleOrderEvent(OrderEvent event) {
        log.info("📥 NHẬN ĐƯỢC SỰ KIỆN ĐƠN HÀNG: {}", event);

        try {
            // Tìm thuốc theo medicineId
            Medicine medicine = medicineRepository.findById(event.getMedicineId())
                    .orElseThrow(() -> new RuntimeException("Không tìm thấy thuốc: " + event.getMedicineId()));

            // Kiểm tra tồn kho
            if (medicine.getStock() < event.getQuantity()) {
                log.error("❌ Không đủ tồn kho! Thuốc: {}, Yêu cầu: {}, Hiện có: {}",
                        medicine.getName(), event.getQuantity(), medicine.getStock());
                return;
            }

            // Trừ tồn kho
            int newStock = medicine.getStock() - event.getQuantity();
            medicine.setStock(newStock);
            medicine.setUpdatedAt(LocalDateTime.now());

            medicineRepository.save(medicine);

            log.info("✅ ĐÃ CẬP NHẬT KHO THÀNH CÔNG! Thuốc: {} | Số lượng trừ: {} | Tồn kho còn: {}",
                    medicine.getName(), event.getQuantity(), newStock);

        } catch (Exception e) {
            log.error("❌ LỖI khi xử lý sự kiện cập nhật kho: {}", e.getMessage());
        }
    }
}