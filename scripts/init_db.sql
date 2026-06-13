-- scripts/init_db.sql
-- Se ejecuta automáticamente la primera vez que arranca el contenedor

-- Base de datos para metadatos del pipeline
CREATE DATABASE finflow_metadata;

-- Base de datos para resultados analíticos (Gold layer)
CREATE DATABASE finflow_analytics;

-- Confirmar creación
\echo '>>> Bases de datos FinFlow creadas correctamente'