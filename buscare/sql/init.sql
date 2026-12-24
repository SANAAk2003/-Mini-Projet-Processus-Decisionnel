-- Base source (maintenance) + schéma de restitution "gold"
CREATE TABLE bus (bus_id text PRIMARY KEY, modele text NOT NULL);
CREATE TABLE pannes (
  panne_id text PRIMARY KEY, bus_id text NOT NULL REFERENCES bus, debut timestamptz NOT NULL,
  composant text NOT NULL, gravite text NOT NULL);
CREATE TABLE ordres_travail (
  ordre_id text PRIMARY KEY, panne_id text REFERENCES pannes, bus_id text NOT NULL REFERENCES bus,
  type text NOT NULL CHECK (type IN ('correctif','preventif')),
  ouvert_le timestamptz NOT NULL, cloture_le timestamptz, cout numeric(10,2),
  technicien text);  -- donnée personnelle : exclue du CDC

CREATE PUBLICATION dbz_publication FOR TABLE pannes, ordres_travail;

CREATE SCHEMA gold;
CREATE TABLE gold.live_status (bus_id text, ts timestamp, lat double precision, lon double precision,
  tp3 double precision, oil_temp double precision, motor_current double precision);
CREATE TABLE gold.alerts (bus_id text, hour timestamp, probability double precision, created_at timestamp);
CREATE TABLE gold.heartbeat (at timestamp);
CREATE TABLE gold.flux (at timestamp, messages bigint, bus_actifs bigint, tp3_moyen double precision,
  temp_huile_moyenne double precision);
CREATE TABLE gold.cube (modele text, jour date, bus_heures bigint, tp3_moyen double precision,
  temp_huile_moyenne double precision, pannes bigint);
CREATE TABLE gold.kpis (jour date, disponibilite double precision, pannes bigint,
  mtbf_jours double precision, cout_correctif double precision);
CREATE TABLE gold.to_inspect (bus_id text, hour timestamp, probability double precision);

-- Moindre privilège : les outils de restitution ne lisent que le schéma gold
CREATE ROLE bi_reader LOGIN PASSWORD 'bi_reader';
GRANT USAGE ON SCHEMA gold TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO bi_reader;
