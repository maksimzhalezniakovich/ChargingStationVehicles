INSERT INTO operators (code, name, status)
VALUES ('demo', 'Demo Operator', 'ACTIVE')
ON CONFLICT (code) DO NOTHING;

INSERT INTO stations (station_id, operator_id, status, model)
SELECT
    'ST-' || lpad(i::text, 6, '0'),
    o.id,
    'ACTIVE',
    'DemoStation'
FROM generate_series(1, 1500) AS i
CROSS JOIN operators o
WHERE o.code = 'demo'
ON CONFLICT (station_id) DO NOTHING;

INSERT INTO connectors (station_id, connector_id, status, power_kw)
SELECT s.id, 'CCS-01', 'ACTIVE', 50.0
FROM stations s
JOIN operators o ON o.id = s.operator_id
WHERE o.code = 'demo'
ON CONFLICT (station_id, connector_id) DO NOTHING;

INSERT INTO api_keys (key_hash, operator_id, status)
SELECT encode(digest('dev-station-key', 'sha256'), 'hex'), o.id, 'ACTIVE'
FROM operators o
WHERE o.code = 'demo'
ON CONFLICT (key_hash) DO NOTHING;
