package com.example.mq.common.observation;

import jakarta.servlet.FilterChain;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 9: unit-тесты CorrelationIdFilter — HTTP-линия correlationId:
 *
 * <ul>
 *   <li>заголовок клиента X-Correlation-Id проходит в MDC и в ответ;</li>
 *   <li>нет заголовка — генерируется UUID (и возвращается клиенту —
 *       «чек» для поиска логов запроса);</li>
 *   <li>MDC очищается в finally даже при ошибке downstream
 *       (потоки Tomcat переиспользуются — «чужой» cid сломал бы логи).</li>
 * </ul>
 */
class CorrelationIdFilterTest {

    private final CorrelationIdFilter filter = new CorrelationIdFilter();

    /** filter -> MDC-check -> (опционально) бросаем исключение. */
    private FilterChain chainRunning(Runnable inside) {
        return (req, res) -> inside.run();
    }

    @AfterEach
    void cleanMdc() {
        CorrelationContext.end();
    }

    @Test
    void clientCorrelationId_propagatedToMdcAndResponse() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(CorrelationContext.HTTP_HEADER, "cid-client");
        MockHttpServletResponse res = new MockHttpServletResponse();
        StringBuilder seen = new StringBuilder();

        filter.doFilter(req, res, chainRunning(() ->
                seen.append(CorrelationContext.current())));

        assertThat(seen.toString()).isEqualTo("cid-client");
        assertThat(res.getHeader(CorrelationContext.HTTP_HEADER)).isEqualTo("cid-client");
        assertThat(CorrelationContext.current()).as("MDC очищен после фильтра").isNull();
    }

    @Test
    void noClientHeader_uuidGeneratedAndReturned() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest();
        MockHttpServletResponse res = new MockHttpServletResponse();
        StringBuilder seen = new StringBuilder();

        filter.doFilter(req, res, chainRunning(() ->
                seen.append(CorrelationContext.current())));

        String generated = res.getHeader(CorrelationContext.HTTP_HEADER);
        assertThat(generated).isNotNull().isNotBlank();
        // действительно UUID
        assertThat(UUID.fromString(generated).toString()).isEqualTo(generated);
        // фильтр и ответ дали один и тот же id
        assertThat(seen.toString()).isEqualTo(generated);
        assertThat(CorrelationContext.current()).isNull();
    }

    @Test
    void downstreamError_mdcStillCleared() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest();
        req.addHeader(CorrelationContext.HTTP_HEADER, "cid-err");
        MockHttpServletResponse res = new MockHttpServletResponse();
        FilterChain chain = (rq, rs) -> {
            throw new IllegalStateException("downstream exploded");
        };

        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                filter.doFilter(req, res, chain))
                .isInstanceOf(IllegalStateException.class);

        assertThat(CorrelationContext.current())
                .as("MDC очищен даже при ошибке downstream").isNull();
    }
}
