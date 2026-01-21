package com.example.sports.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class EventStatusResponse {
    private String eventId;
    private EventState status;
    private boolean jobScheduled;
}
