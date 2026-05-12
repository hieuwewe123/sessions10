package com.pharmacy.event;

import lombok.*;

import java.time.LocalDateTime;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ExpirationWarningEvent {

    private String warningId;
    private List<MedicineWarning> medicines;
    private int totalWarningCount;
    private LocalDateTime timestamp;
}

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class MedicineWarning {
    private String medicineId;
    private String name;
    private Integer stock;
    private LocalDateTime expirationDate;
    private int daysUntilExpired;
}