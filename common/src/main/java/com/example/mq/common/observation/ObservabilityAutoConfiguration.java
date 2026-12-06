package com.example.mq.common.observation;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;

/**
 * Этап 9: авто-настройка наблюдаемости (common).
 *
 * <p>Объявлена в {@code META-INF/spring/...AutoConfiguration.imports} common-
 * модуля, поэтому подключается КО всем веб-сервисам проекта БЕЗ явной
 * прописи в каждом сервисе (один источник правды):
 *
 * <ul>
 *   <li>{@link CorrelationIdFilter} — correlationId (X-Correlation-Id) в
 *       MDC на время каждого HTTP-запроса + эхо id в ответном заголовке
 *       (см. README «Этап 9»);</li>
 *   <li>логи всех сервисов несут {@code [cid:...]} — logback-паттерн в
 *       common/src/main/resources/logback-spring.xml.</li>
 * </ul>
 *
 * <p>Сработает только в веб-приложениях ({@code @ConditionalOnWebApplication}):
 * unit-тесты и не-веб-контексты common'а не затрагиваются. Сервис может
 * переопределить фильтр своим бэном (ConditionalOnMissingBean).
 */
@AutoConfiguration
@ConditionalOnWebApplication
public class ObservabilityAutoConfiguration {

    /** ПЕРВЫМ по порядку: MDC должен быть на месте до контроллера и до любых interceptors. */
    @Bean
    @ConditionalOnMissingBean(CorrelationIdFilter.class)
    public FilterRegistrationBean<CorrelationIdFilter> correlationIdFilter() {
        FilterRegistrationBean<CorrelationIdFilter> registration =
                new FilterRegistrationBean<>(new CorrelationIdFilter());
        registration.addUrlPatterns("/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return registration;
    }
}
