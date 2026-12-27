package com.reservationplatform.inventory.chaos;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ChaosConfig {

    @Bean
    AvailabilityLatency availabilityLatency(@Value("${inventory.chaos.availability-latency-ms:0}") long initialMillis) {
        return new AvailabilityLatency(initialMillis);
    }
}
