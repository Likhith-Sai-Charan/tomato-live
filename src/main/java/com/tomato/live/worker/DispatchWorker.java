package com.tomato.live.worker;

import com.tomato.live.config.RabbitConfig;
import com.tomato.live.service.TomatoService;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class DispatchWorker {
    private final TomatoService s;

    public DispatchWorker(TomatoService s) {
        this.s = s;
    }

    @RabbitListener(queues = RabbitConfig.DISPATCH_QUEUE)
    public void dispatch(String id) {
        try {
            s.dispatch(UUID.fromString(id));
        } catch (Exception e) {
            System.err.println("Dispatch failed for " + id + ": " + e.getMessage());
        }
    }
}