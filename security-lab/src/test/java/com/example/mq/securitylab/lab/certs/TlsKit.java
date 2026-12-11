package com.example.mq.securitylab.lab.certs;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;

/**
 * Этап 15: генерация SELF-SIGNED сертификатов для security-лаборатории.
 *
 * <p>Цепочка: собственный CA («MQ Study Security CA», 10 лет) подписывает
 * один серверный сертификат со списком SAN (localhost + имена контейнеров
 * брокеров). Все клиенты (Kafka/JVM/RabbitMQ) доверяют только CA.
 *
 * <p>Генерация выполняется в одноразовом контейнере {@code alpine} (openssl)
 * — без зависимости от инструментов хоста. Результат:
 *
 * <ul>
 *   <li>{@code ca.crt} — сертификат CA (PEM);</li>
 *   <li>{@code server.crt} / {@code server.key} — серверный сертификат/ключ
 *       (PEM) — для RabbitMQ;</li>
 *   <li>{@code server.p12} — PKCS12 (ключ + сертификат + CA-цепочка) —
 *       keystore для Kafka;</li>
 *   <li>{@code truststore.p12} — PKCS12 только с CA — truststore для
 *       JVM-клиентов (Kafka producer/consumer, AMQP-клиент).</li>
 * </ul>
 *
 * <p><b>Учебный режим</b>: пароль хранилищ — {@link #STORE_PASSWORD},
 * CA самоподписанный, без CRL/OCSP. Для продакшена: внешний CA (или
 * cert-manager/Vault), ротация ключей, mTLS вместо однонаправленного
 * server-auth.
 */
public final class TlsKit implements AutoCloseable {

    public static final String IMAGE = "alpine:3.20";

    /** Пароль PKCS12-хранилищ (лабораторный, не продакшен). */
    public static final String STORE_PASSWORD = "changeit";

    private static final Pattern SECTION = Pattern.compile(
            "====MQSEC15:([a-z0-9.]+)====\r?\n(.*?)\r?\n====MQSEC15END:\\1====", Pattern.DOTALL);

    /**
     * Скрипт: генерация CA + серверного сертификата (SAN из SAN_LIST),
     * сборка PKCS12-хранилищ, манифест в stdout (PEM — как есть,
     * PKCS12 — base64, чтобы бинарь пережил текстовый канал).
     */
    private static final String SCRIPT = """
            set -e
            apk add --no-cache openssl >/dev/null 2>&1
            cd /tmp
            openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt \\
              -days 3650 -subj "/CN=MQ Study Security CA" \\
              -addext "basicConstraints=critical,CA:TRUE" >/dev/null 2>&1
            openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr \\
              -subj "/CN=MQ Study Server" >/dev/null 2>&1
            printf 'subjectAltName=DNS:%s\\nextendedKeyUsage=serverAuth,clientAuth\\n' "$SAN_LIST" > san.cnf
            openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \\
              -out server.crt -days 3650 -extfile san.cnf >/dev/null 2>&1
            openssl pkcs12 -export -out server.p12 -inkey server.key -in server.crt \\
              -certfile ca.crt -name server -passout pass:changeit
            openssl pkcs12 -export -out truststore.p12 -in ca.crt -nokeys \\
              -name ca -passout pass:changeit
            for f in ca.crt server.crt server.key server.p12 truststore.p12; do
              echo "====MQSEC15:$f===="
              if [ "$f" = "server.p12" ] || [ "$f" = "truststore.p12" ]; then
                base64 -w0 "$f"
              else
                cat "$f"
              fi
              echo ""
              echo "====MQSEC15END:$f===="
            done | tee /tmp/mqsec15-manifest.txt
            tail -f /dev/null
            """;

    private final Path dir;
    private final GenericContainer<?> container;

    /**
     * @param sans SAN-список (DNS-имена, которые клиенты/брокеры будут
     *             использовать для hostname-проверки: localhost + имена узлов)
     */
    public TlsKit(List<String> sans) {
        List<String> allSans = new ArrayList<>(sans);
        if (!allSans.contains("localhost")) {
            allSans.add(0, "localhost");
        }
        try {
            this.dir = Files.createTempDirectory("mqsec15-tls");
        } catch (IOException e) {
            throw new IllegalStateException("cannot create temp dir for TLS artifacts", e);
        }
        this.container = new GenericContainer<>(DockerImageName.parse(IMAGE))
                .withEnv("SAN_LIST", String.join(",", allSans))
                .withCommand("sh", "-c", SCRIPT)
                .withStartupTimeout(Duration.ofMinutes(3));
        this.container.start();
        String manifest = awaitManifest();
        Matcher m = SECTION.matcher(manifest);
        List<String> found = new ArrayList<>();
        while (m.find()) {
            String name = m.group(1);
            String content = m.group(2);
            try {
                if (name.endsWith(".p12")) {
                    Files.write(dir.resolve(name), Base64.getDecoder().decode(content));
                } else {
                    Files.writeString(dir.resolve(name), content.endsWith("\n") ? content : content + "\n");
                }
                found.add(name);
            } catch (Exception e) {
                throw new IllegalStateException("cannot materialize TLS artifact " + name, e);
            }
        }
        for (String required : List.of("ca.crt", "server.crt", "server.key", "server.p12", "truststore.p12")) {
            if (!found.contains(required)) {
                throw new IllegalStateException("TLS generation missed artifact: " + required + " (found: " + found + ")");
            }
        }
    }

    /** Ждём, пока скрипт в контейнере завершит генерацию и напишет манифест. */
    private String awaitManifest() {
        long deadline = System.currentTimeMillis() + 120_000;
        while (System.currentTimeMillis() < deadline) {
            try {
                ExecResult r = container.execInContainer(StandardCharsets.UTF_8, "sh", "-c",
                        "test -s /tmp/mqsec15-manifest.txt && grep -q 'MQSEC15END:truststore.p12' /tmp/mqsec15-manifest.txt"
                                + " && cat /tmp/mqsec15-manifest.txt");
                if (r.getExitCode() == 0) {
                    return r.getStdout();
                }
            } catch (IOException | InterruptedException e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted while waiting for TLS generation", e);
                }
            }
            sleep(500);
        }
        throw new IllegalStateException("TLS certificate generation timed out (120s)");
    }

    public Path caCrt() {
        return dir.resolve("ca.crt");
    }

    public Path serverCrt() {
        return dir.resolve("server.crt");
    }

    public Path serverKey() {
        return dir.resolve("server.key");
    }

    /** PKCS12 keystore (ключ + сертификат + CA) — для Kafka. */
    public Path serverP12() {
        return dir.resolve("server.p12");
    }

    /** PKCS12 truststore (только CA) — для JVM-клиентов. */
    public Path truststoreP12() {
        return dir.resolve("truststore.p12");
    }

    /**
     * SSLContext, доверяющий нашему CA. Сертификат брокера проверяется
     * по цепочке (chain validation); SAN-совпадение хоста Kafka-клиент
     * проверяет отдельно (ssl.endpoint.identification.algorithm=https).
     */
    public SSLContext sslContext() throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(truststoreP12())) {
            ks.load(in, STORE_PASSWORD.toCharArray());
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ks);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, tmf.getTrustManagers(), null);
        return ctx;
    }

    @Override
    public void close() {
        try {
            container.stop();
        } catch (Exception ignored) {
            // лаборатория: контейнер одноразовый
        }
        try {
            if (dir != null) {
                try (var s = Files.walk(dir)) {
                    s.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException ignored) {
                        }
                    });
                }
            }
        } catch (IOException ignored) {
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
