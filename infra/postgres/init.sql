-- Инициализация БД при первом старте контейнера PostgreSQL.
-- orderdb создаётся автоматически (POSTGRES_DB=orderdb).
-- paymentdb нужен payment-service (у каждого сервиса своя БД).
CREATE DATABASE paymentdb;
