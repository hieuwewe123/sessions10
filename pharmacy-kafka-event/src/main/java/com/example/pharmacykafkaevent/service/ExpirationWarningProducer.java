package com.pharmacy.service;

import com.pharmacy.entity.Medicine;
import com.pharmacy.event.ExpirationWarningEvent;
import com.pharmacy.event.MedicineWarning;
import com.pharmacy.repository.MedicineRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class ExpirationWarningProducer {

    private final KafkaTemplate<String, ExpirationWarningEvent> kafkaTemplate;
    private final MedicineRepository medicineRepository;

    private static final String TOPIC = "pharmacy-notifications";

    @Scheduled(cron = "0 0 8 * * ?")   // Chạy lúc 8h sáng hàng ngày
    // @Scheduled(fixedRate = 60000)   // Test: chạy mỗi 60 giây
    public void checkExpiringMedicines() {
        log.info("🔍 Bắt đầu quét thuốc sắp hết hạn...");

        LocalDate today = LocalDate.now();
        LocalDate warningDate = today.plusDays(30); // Cảnh báo trước 30 ngày

        List<Medicine> expiringList = medicineRepository.findAll().stream()
                .filter(m -> m.getExpirationDate() != null)
                .filter(m -> m.getExpirationDate().toLocalDate().isBefore(warningDate))
                .filter(m -> m.getStock() > 0)
                .toList();

        if (expiringList.isEmpty()) {
            log.info("✅ Không có thuốc nào sắp hết hạn.");
            return;
        }

        List<MedicineWarning> warnings = expiringList.stream()
                .map(m -> {
                    int daysLeft = (int) ChronoUnit.DAYS.between(today, m.getExpirationDate().toLocalDate());
                    return MedicineWarning.builder()
                            .medicineId(m.getMedicineId())
                            .name(m.getName())
                            .stock(m.getStock())
                            .expirationDate(m.getExpirationDate())
                            .daysUntilExpired(daysLeft)
                            .build();
                })
                .collect(Collectors.toList());

        ExpirationWarningEvent event = ExpirationWarningEvent.builder()
                .warningId("WARN-" + UUID.randomUUID().toString().substring(0, 8))
                .medicines(warnings)
                .totalWarningCount(warnings.size())
                .timestamp(LocalDateTime.now())
                .build();

        // Gửi event với reliability cao
        kafkaTemplate.send(TOPIC, "expiration-warning", event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("❌ Gửi cảnh báo thất bại", ex);
                    } else {
                        log.info("✅ ĐÃ GỬI CẢNH BÁO HẾT HẠN! Số lượng: {} loại thuốc", warnings.size());
                    }
                });
    }
}