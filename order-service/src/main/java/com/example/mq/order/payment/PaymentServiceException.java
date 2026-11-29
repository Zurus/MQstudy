package com.example.mq.order.payment;

import org.springframework.web.client.RestClientException;

/** payment-service вернул ошибку уровня HTTP (4xx/5xx). */
public class PaymentServiceException extends RestClientException {

    public PaymentServiceException(String message) {
        super(message);
    }
}
