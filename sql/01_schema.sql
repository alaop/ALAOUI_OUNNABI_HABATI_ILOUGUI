-- =====================================================
-- Phase 1 : schéma de la base air_quality
-- =====================================================

-- Référentiel des capteurs (utile pour le clustering M3 et le catalogue M4)
CREATE TABLE IF NOT EXISTS sensors (
    sensor_id     VARCHAR(20) PRIMARY KEY,
    name          VARCHAR(100) NOT NULL,
    zone_type     VARCHAR(20)  NOT NULL CHECK (zone_type IN ('industrielle','residentielle','trafic')),
    lat           DOUBLE PRECISION NOT NULL,
    lon           DOUBLE PRECISION NOT NULL,
    installed_at  TIMESTAMPTZ DEFAULT NOW()
);

-- Messages bruts reçus depuis le topic raw_data
CREATE TABLE IF NOT EXISTS raw_measurements (
    id           BIGSERIAL PRIMARY KEY,
    sensor_id    VARCHAR(20),
    event_ts     TIMESTAMPTZ,
    payload      JSONB NOT NULL,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_raw_event_ts ON raw_measurements (event_ts);

-- Mesures nettoyées + métriques glissantes (topic processed_data)
CREATE TABLE IF NOT EXISTS processed_measurements (
    sensor_id          VARCHAR(20) NOT NULL,
    event_ts           TIMESTAMPTZ NOT NULL,
    pm2_5              REAL,
    pm10               REAL,
    no2                REAL,
    o3                 REAL,
    temperature        REAL,
    humidity           REAL,
    status             VARCHAR(20),
    is_valid           BOOLEAN NOT NULL,
    validation_errors  TEXT[],
    pm2_5_avg_1h       REAL,
    pm10_avg_1h        REAL,
    no2_avg_1h         REAL,
    is_anomaly         BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at        TIMESTAMPTZ NOT NULL,
    processed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (sensor_id, event_ts)          -- élimine les doublons
);
CREATE INDEX IF NOT EXISTS idx_processed_event_ts ON processed_measurements (event_ts);

-- Anomalies détectées par les règles métier (topic anomalies)
CREATE TABLE IF NOT EXISTS anomalies (
    id            BIGSERIAL PRIMARY KEY,
    sensor_id     VARCHAR(20) NOT NULL,
    event_ts      TIMESTAMPTZ NOT NULL,
    category      VARCHAR(20) NOT NULL CHECK (category IN ('pollution','panne_capteur')),
    anomaly_type  VARCHAR(40) NOT NULL,   -- seuil_depasse, pic_soudain, capteur_bloque, valeur_impossible, capteur_silencieux, incoherence_pm
    metric        VARCHAR(20),
    value         REAL,
    threshold     REAL,
    severity      VARCHAR(10) CHECK (severity IN ('faible','moyenne','elevee')),
    detected_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_anomalies_event_ts ON anomalies (event_ts);

-- Anomalies injectées par le simulateur = labels (vérité terrain) pour M3
CREATE TABLE IF NOT EXISTS ground_truth_anomalies (
    id             BIGSERIAL PRIMARY KEY,
    sensor_id      VARCHAR(20) NOT NULL,
    event_ts       TIMESTAMPTZ NOT NULL,
    injected_type  VARCHAR(40) NOT NULL,
    metric         VARCHAR(20),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Agrégats quotidiens (batch), format long : une ligne par capteur/jour/métrique
CREATE TABLE IF NOT EXISTS daily_aggregates (
    day           DATE NOT NULL,
    sensor_id     VARCHAR(20) NOT NULL,
    metric        VARCHAR(20) NOT NULL,
    avg_value     REAL,
    min_value     REAL,
    max_value     REAL,
    nb_mesures    INTEGER,
    nb_anomalies  INTEGER,
    computed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (day, sensor_id, metric)       -- rend le batch idempotent
);

-- Avancement du streaming : lu par les Sensors Airflow (M2)
CREATE TABLE IF NOT EXISTS stream_progress (
    consumer_name       VARCHAR(50) PRIMARY KEY,
    last_event_ts       TIMESTAMPTZ,
    last_heartbeat      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    messages_processed  BIGINT NOT NULL DEFAULT 0
);

-- Métriques DataOps : lues par les dashboards (M4)
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id              BIGSERIAL PRIMARY KEY,
    pipeline        VARCHAR(50) NOT NULL,      -- streaming_consumer, daily_batch
    window_start    TIMESTAMPTZ,
    window_end      TIMESTAMPTZ,
    nb_messages     INTEGER,
    nb_invalid      INTEGER,
    nb_anomalies    INTEGER,
    avg_latency_ms  REAL,
    p95_latency_ms  REAL,
    duration_ms     REAL,                      -- durée d'exécution (batch)
    status          VARCHAR(20) NOT NULL DEFAULT 'success',
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Descriptions (récupérables automatiquement par le catalogue M4)
COMMENT ON TABLE sensors                IS 'Référentiel des capteurs IoT simulés';
COMMENT ON TABLE raw_measurements       IS 'Source : topic Kafka raw_data. Messages bruts';
COMMENT ON TABLE processed_measurements IS 'Créée par le consumer depuis raw_data : données validées + moyennes 1h';
COMMENT ON TABLE anomalies              IS 'Créée par le consumer : anomalies détectées par règles métier';
COMMENT ON TABLE ground_truth_anomalies IS 'Créée par le simulateur : anomalies injectées (labels ML)';
COMMENT ON TABLE daily_aggregates       IS 'Créée par le batch quotidien depuis processed_measurements';
COMMENT ON TABLE stream_progress        IS 'Heartbeat du consumer, utilisé par les Sensors Airflow';
COMMENT ON TABLE pipeline_metrics       IS 'Métriques DataOps : volume, invalides, latence';