package com.example.mq.audit.api;

import com.example.mq.audit.domain.AuditEntry;
import com.example.mq.audit.persistence.AuditEntryRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * API audit-service (этап 4): последние записи журнала аудита.
 */
@RestController
@RequestMapping("/audits")
public class AuditController {

    private final AuditEntryRepository repository;

    public AuditController(AuditEntryRepository repository) {
        this.repository = repository;
    }

    @GetMapping
    public List<AuditResponse> list() {
        return repository.findTop100ByOrderByReceivedAtDesc().stream()
                .map(AuditResponse::from)
                .toList();
    }
}
