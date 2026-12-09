-- Удаляет демонстрационный ключ, если seed отключён.
-- V2 создаёт dev-station-key для локального стенда; в production
-- DEMO_SEED_KEY=false удаляет его отдельной миграцией.
DELETE FROM api_keys
WHERE '${demoKey}' <> 'true'
  AND key_hash = encode(digest('dev-station-key', 'sha256'), 'hex');
