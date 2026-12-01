-- Инициализация БД при первом старте контейнера PostgreSQL.
-- orderdb создаётся автоматически (POSTGRES_DB=orderdb).
-- У каждого сервиса своя БД (этап 4: +inventorydb, +auditdb;
-- notification-service БД не использует — уведомления в памяти).
CREATE DATABASE paymentdb;
CREATE DATABASE inventorydb;
CREATE DATABASE auditdb;
