package com.tomato.live.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitConfig {
    public static final String DISPATCH_QUEUE = "tomato.dispatch";
    public static final String DISPATCH_EXCHANGE = "tomato.exchange";
    public static final String DISPATCH_ROUTING_KEY = "dispatch";

    @Bean
    public Queue dispatchQueue() {
        return new Queue(DISPATCH_QUEUE, true);
    }

    @Bean
    public DirectExchange dispatchExchange() {
        return new DirectExchange(DISPATCH_EXCHANGE);
    }

    @Bean
    public Binding dispatchBinding() {
        return BindingBuilder.bind(dispatchQueue()).to(dispatchExchange()).with(DISPATCH_ROUTING_KEY);
    }
}