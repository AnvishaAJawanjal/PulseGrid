CREATE TABLE IF NOT EXISTS public.anomalies (
    event_id uuid NOT NULL REFERENCES public.telemetry(event_id),
    kind varchar(32) NOT NULL,
    vehicle_id varchar(8) NOT NULL,
    event_time timestamptz NOT NULL,
    detected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    severity text NOT NULL CHECK (severity IN ('medium','high')),
    reason varchar(160) NOT NULL,
    PRIMARY KEY (event_id, kind)
);
CREATE INDEX IF NOT EXISTS anomalies_recent ON public.anomalies
    (event_time DESC, event_id DESC, kind);
CREATE INDEX IF NOT EXISTS anomalies_vehicle ON public.anomalies
    (vehicle_id, event_time DESC);
GRANT INSERT ON public.anomalies TO pulsegrid_writer;
GRANT SELECT ON public.anomalies TO pulsegrid_reader;
