package com.example.mq.exactlyoncelab.lab;

/**
 * Этап 13 (exactly-once lab): «краш» процесса посреди обработки.
 *
 * <p>Учебная симуляция: бросается в точке, которая в реальный краш-сценарий
 * совпадает с моментом потери состояния процесса (commit уже сделан / ещё не
 * сделан). В integration-тесте JVM не убиваем (убили бы сам тест) — вместо
 * этого:
 * <ul>
 *   <li>plain consumer: «краш» = выброс исключения из цикла чтения, дальше
 *       consumer закрывается и поднимается новый с тем же group id — ровно то,
 *       что делает рестарт процесса (offsets уже в брокере);</li>
 *   <li>Kafka Streams: «краш» = необработанное исключение в processor —
 *       транзакция задачи abort'ится, задача перезапускается с последнего
 *       commit'нутого offset'а (EOS-восстановление), приложение живёт.</li>
 * </ul>
 */
public class CrashException extends RuntimeException {

    public CrashException(String message) {
        super(message);
    }
}
