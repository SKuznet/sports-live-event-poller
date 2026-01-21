package com.example.sports.controller;

import com.example.sports.model.EventStatusRequest;
import com.example.sports.model.EventStatusResponse;
import com.example.sports.service.EventLifecycleService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/events")
public class EventStatusController {

    private final EventLifecycleService lifecycleService;

    public EventStatusController(EventLifecycleService lifecycleService) {
        this.lifecycleService = lifecycleService;
    }

    @PostMapping("/status")
    public ResponseEntity<EventStatusResponse> updateStatus(@Valid @RequestBody EventStatusRequest request) {
        return ResponseEntity.ok(lifecycleService.updateStatus(request));
    }
}
