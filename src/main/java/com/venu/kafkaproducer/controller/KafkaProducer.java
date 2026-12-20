package com.venu.kafkaproducer.controller;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class KafkaProducer {

  @GetMapping(path = "", produces = MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<String> ping() {
    return ResponseEntity.status(200).body("success");
  }
}
