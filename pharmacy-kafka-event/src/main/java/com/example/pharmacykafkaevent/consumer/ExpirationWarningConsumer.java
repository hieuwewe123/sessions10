package com.pharmacy.consumer;

import com.pharmacy.entity.Medicine;
import com.pharmacy.event.ExpirationWarningEvent;
import com.pharmacy.repository.MedicineRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Component
@RequiredArgsConstructor
public class ExpirationWarningConsumer {

    private final MedicineRepository medicineRepository;

    @KafkaListener(
            topics = "pharmacy-notifications",
            groupId = "pharmacy-expiration-warning-group"
    )
    @Transactional
    public void handleExpirationWarning(ExpirationWarningEvent event) {
        log.info("📢 NHẬN CẢNH BÁO HẾT HẠN - {} loại thuốc", event.getTotalWarningCount());

        event.getMedicines().forEach(warning -> {
            medicineRepository.findById(warning.getMedicineId()).ifPresent(medicine -> {
                medicine.setNeedsRestock(true);
                medicine.setUpdatedAt(LocalDateTime.now());
                medicineRepository.save(medicine);

                log.warn("⚠️ CẢNH BÁO: {} | Còn {} ngày hết hạn | Stock: {}",
                        warning.getName(), warning.getDaysUntilExpired(), warning.getStock());
            });
        });

        log.info("✅ ĐÃ CẬP NHẬT TRẠNG THÁI CẦN NHẬP HÀNG cho {} loại thuốc.", event.getTotalWarningCount());
    }
}