package com.example.pharmacy.controller;

import com.example.pharmacy.service.OrderEventProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderEventProducer orderEventProducer;

    @PostMapping("/sell")
    public ResponseEntity<String> sellMedicine(@RequestBody SellRequest request) {

        // Gửi event sang Kafka
        orderEventProducer.sendOrderEvent(request.getMedicineId(), request.getQuantity());

        return ResponseEntity.ok("Thanh toán thành công! Đơn hàng đã được ghi nhận.");
    }
}

// DTO
class SellRequest {
    private String medicineId;
    private Integer quantity;

    // Getters & Setters
    public String getMedicineId() { return medicineId; }
    public void setMedicineId(String medicineId) { this.medicineId = medicineId; }
    public Integer getQuantity() { return quantity; }
    public void setQuantity(Integer quantity) { this.quantity = quantity; }
}