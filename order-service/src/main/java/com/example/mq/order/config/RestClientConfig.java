package com.example.mq.order.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

@Configuration
@EnableConfigurationProperties(PaymentServiceProperties.class)
public class RestClientConfig {

    /**
     * RestClient для payment-service с явными таймаутами:
     * без них down-инстанс противника мог бы блокировать поток на дефолтных значениях.
     */
    @Bean
    public RestClient paymentServiceRestClient(RestClient.Builder builder,
                                               PaymentServiceProperties props) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofMillis(props.connectTimeoutMs()));
        factory.setReadTimeout(Duration.ofMillis(props.readTimeoutMs()));
        return builder
                .baseUrl(props.baseUrl())
                .requestFactory(factory)
                .build();
    }
}
