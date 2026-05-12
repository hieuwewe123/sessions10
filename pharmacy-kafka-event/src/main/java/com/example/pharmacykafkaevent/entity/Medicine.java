package com.pharmacy.entity;

import jakarta.persistence.*;
import lombok.*;

import java.time.LocalDateTime;

@Entity
@Table(name = "medicines")
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Medicine {

    @Id
    private String medicineId;

    private String name;
    private Integer stock;
    private Double price;

    private LocalDateTime updatedAt;
}