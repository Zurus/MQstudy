package com.example.mq.order.payment;

import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/**
 * HTTP-клиент payment-service (этап 1).
 * С этапа 2 замена на асинхронную публикацию события.
 */
@Component
public class PaymentClient {

    private final RestClient restClient;

    public PaymentClient(RestClient paymentServiceRestClient) {
        this.restClient = paymentServiceRestClient;
    }

    public PaymentResponse createPayment(PaymentRequest request) {
        return restClient.post()
                .uri("/api/payments")
                .body(request)
                .retrieve()
                .onStatus(HttpStatusCode::isError, (req, res) -> {
                    throw new PaymentServiceException(
                            "payment-service responded with HTTP " + res.getStatusCode()
                                    + " for payment request " + request.orderId());
                })
                .body(PaymentResponse.class);
    }
}
