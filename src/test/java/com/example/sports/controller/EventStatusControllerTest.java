package com.example.sports.controller;

import com.example.sports.model.EventState;
import com.example.sports.model.EventStatusResponse;
import com.example.sports.service.EventLifecycleService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventStatusController.class)
class EventStatusControllerTest {

    @Autowired
    MockMvc mockMvc;

    @Autowired
    ObjectMapper objectMapper;

    @MockitoBean
    EventLifecycleService lifecycleService;

    @Test
    void updateStatus_validationFails_whenEventIdMissing() throws Exception {
        String payload = "{\"status\":\"LIVE\"}";

        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isBadRequest());
    }

    @Test
    void updateStatus_validationFails_whenStatusMissing() throws Exception {
        String payload = "{\"eventId\":\"123\"}";

        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isBadRequest());
    }

    @Test
    void updateStatus_happyPath_returnsServiceResponse() throws Exception {
        when(lifecycleService.updateStatus(any()))
                .thenReturn(new EventStatusResponse("123", EventState.LIVE, true));

        String payload = objectMapper.writeValueAsString(new com.example.sports.model.EventStatusRequest("123", EventState.LIVE));

        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.eventId").value("123"))
                .andExpect(jsonPath("$.status").value("LIVE"))
                .andExpect(jsonPath("$.jobScheduled").value(true));

        verify(lifecycleService).updateStatus(any());
    }
}
