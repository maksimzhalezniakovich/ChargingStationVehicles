-- Read-only пользователь для Audit API.
-- Пароль локального стенда; в production задаётся отдельно.

-- Только SELECT: запись невозможна на уровне прав.
-- Настройку readonly=1 не ставим: она запрещает и max_execution_time.
CREATE USER IF NOT EXISTS audit IDENTIFIED BY 'audit';
GRANT SELECT ON telemetry.* TO audit;
