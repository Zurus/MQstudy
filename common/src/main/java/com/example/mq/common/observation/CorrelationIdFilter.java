package com.example.mq.common.observation;

import jakarta.servlet.Filter;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.FilterChain;
import java.io.IOException;

/**
 * ЗАГЛУШКА (ветка learn, P5): пропуск запроса без correlation-контекста —
 * восстанавливается в задаче 23 (X-Correlation-Id: прочитать/сгенерировать,
 * MDC на время запроса, эхо в ответном заголовке).
 *
 * <p>Эталон:
 * <pre>
 *   git show reference/v1.0:common/src/main/java/com/example/mq/common/observation/CorrelationIdFilter.java
 * </pre>
 *
 * <p>Заглушка — passthrough: REST-эндпоинты работают, но correlationId
 * в MDC не попадает (логирование без [cid] — осознанное «красное»
 * состояние до задачи 23).
 */
public class CorrelationIdFilter implements Filter {

    @Override
    public void doFilter(ServletRequest request, ServletResponse response,
                         FilterChain chain) throws IOException, ServletException {
        // заглушка P5: passthrough (задача 23)
        chain.doFilter(request, response);
    }
}
