package com.example.mq.common.observation;

import jakarta.servlet.Filter;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.UUID;

/**
 * Этап 9: correlationId в HTTP-линии.
 *
 * <p>Для КАЖДОГО HTTP-запроса:
 * <ol>
 *   <li>читает заголовок {@link CorrelationContext#HTTP_HEADER}
 *       ({@code X-Correlation-Id}); если клиент не прислал — генерирует
 *       новый UUID (идемпотентный повтор запроса может передать свой
 *       исходный id — тогда сценарий прослеживается от клиента);</li>
 *   <li>ставит его в MDC — все логи запроса (контроллер, сервис,
 *       публикация события) несут {@code [cid:...]};</li>
 *   <li>возвращает тот же id в ОТВЕТЕ (заголовок X-Correlation-Id) —
 *       клиент получает «чек» и может найти логи своего запроса;</li>
 *   <li>в finally убирает из MDC (потоки Tomcat переиспользуются).</li>
 * </ol>
 *
 * <p>С этого момента correlationId живёт в событии (поле конверта),
 * которого создаст запрос, и дальше — в заголовках сообщений и логах
 * всех consumer'ов (см. {@link CorrelationContext}).
 */
public class CorrelationIdFilter implements Filter {

    @Override
    public void doFilter(ServletRequest request, ServletResponse response,
                         jakarta.servlet.FilterChain chain)
            throws IOException, jakarta.servlet.ServletException {
        HttpServletRequest req = (HttpServletRequest) request;
        HttpServletResponse res = (HttpServletResponse) response;

        String correlationId = req.getHeader(CorrelationContext.HTTP_HEADER);
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = UUID.randomUUID().toString();
        }
        CorrelationContext.begin(correlationId);
        res.setHeader(CorrelationContext.HTTP_HEADER, correlationId);
        try {
            chain.doFilter(request, response);
        } finally {
            CorrelationContext.end();
        }
    }
}
