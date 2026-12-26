package com.reservationplatform.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

import com.reservationplatform.common.OutboxAndInboxConfiguration;

/** Owns slot capacity: holds and releases slots. */
@SpringBootApplication
@Import(OutboxAndInboxConfiguration.class)
public class InventoryServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(InventoryServiceApplication.class, args);
    }
}
