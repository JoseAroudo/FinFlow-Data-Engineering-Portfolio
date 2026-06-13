# FinFlow — Financial Data Engineering Platform
### Portfolio Project · Data Engineer · Banca & Fintech

> **Objetivo:** Construir una plataforma de ingeniería de datos de extremo a extremo orientada al sector bancario/fintech, usando datasets públicos reales, arquitectura medallion (Bronze/Silver/Gold), orquestación con Airflow, y entrega de un API analítica — todo ejecutable localmente con Docker y desplegable en la nube.

---

## 1. Por qué este proyecto te posiciona en banca/fintech

Basado en el análisis de ofertas reales (Scotiabank Colombia, Eighteen Eight Data Solutions, Experian, consultoras Azure/Databricks en Bogotá), los reclutadores buscan tres cosas clave que este proyecto demuestra directamente:

| Lo que piden en ofertas | Lo que demuestra FinFlow |
|---|---|
| Pipelines ETL/ELT con PySpark | Ingestión + transformación de datos financieros reales |
| Arquitectura medallion Bronze/Silver/Gold | Tres capas implementadas sobre Delta Lake |
| Orquestación con Apache Airflow | DAGs reales con dependencias y reintentos |
| SQL avanzado + data warehousing | Capa Gold con DuckDB/BigQuery-compatible |
| Cloud (AWS/Azure/GCP) | Dockerizado, listo para deploy en cualquier nube |
| Dominio bancario: riesgo, crédito, pagos | Datasets de tasas de interés, crédito, indicadores macro |
| CI/CD con GitHub Actions | Pipeline automatizado de tests y deploy |
| Monitoreo (Grafana/Prometheus) | Dashboard de calidad de datos en tiempo real |
| FastAPI para exponer datos | API REST de indicadores financieros |
| Calidad de datos (Great Expectations/dbt) | Contratos de datos y validaciones automáticas |

---

## 2. Datasets del repositorio awesome-public-datasets

Todos gratuitos, sin registro. Elige al menos 3 para cruzarlos (eso es lo que hacen los data engineers en banca real).

### Dataset Principal — FRED (Federal Reserve Economic Data)
- **URL:** https://fred.stlouisfed.org/docs/api/fred/
- **Qué tiene:** +800.000 series temporales — tasas de interés, crédito bancario, mora, inflación, desempleo
- **Por qué usarlo:** Es la fuente de datos macro que usan bancos reales en LATAM para modelos de riesgo
- **API gratuita:** Sí, con key gratuita
- **Datasets clave:**
  - `FEDFUNDS` — Federal Funds Rate (tasa de referencia)
  - `DRCCLACBS` — Delinquency Rate on Credit Card Loans (mora en tarjetas)
  - `TOTALSL` — Total Consumer Credit Outstanding (crédito total al consumo)
  - `USREC` — US Recession Indicators

### Dataset Secundario — World Bank Open Data
- **URL:** https://datahelpdesk.worldbank.org/knowledgebase/articles/889392
- **Qué tiene:** Indicadores económicos de 200+ países desde 1960
- **Relevantes para banca:**
  - `FS.AST.DOMS.GD.ZS` — Crédito doméstico al sector privado (% del PIB)
  - `FP.CPI.TOTL.ZG` — Inflación Colombia/LATAM
  - `NY.GDP.MKTP.CD` — PIB en USD
- **API gratuita:** Sí, librería `wbdata` en Python

### Dataset Terciario — BIS Financial Database (Bank for International Settlements)
- **URL:** https://www.bis.org/statistics/full_data_sets.htm
- **Qué tiene:** Estadísticas bancarias internacionales, deuda, derivados
- **Por qué usarlo:** Es literalmente la fuente que usan los bancos centrales; demuestra conocimiento del dominio
- **Formato:** CSV descargable directamente

### Dataset Complementario — Kaggle Credit Card Fraud Detection
- **URL:** https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud
- **Qué tiene:** 284.807 transacciones reales anonimizadas con etiquetas de fraude
- **Por qué usarlo:** Permite simular un pipeline de detección de anomalías (muy pedido en startups como Yuno)

### Dataset de Enriquecimiento — Exchange Rates (awesome-public-datasets → Economics)
- **URL:** https://github.com/datasets/exchange-rates
- **Qué tiene:** Tipos de cambio históricos USD/EUR/COP/BRL
- **Uso:** Enriquecer transacciones con el tipo de cambio del día (típico en pagos internacionales como Yuno)

---

## 3. Arquitectura del Proyecto

```
┌─────────────────────────────────────────────────────────────────┐
│                        FUENTES DE DATOS                         │
│  FRED API  │  World Bank API  │  BIS CSV  │  Kaggle CSV         │
└────────────────────────┬────────────────────────────────────────┘
                         │ Apache Airflow (orquestación)
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    CAPA BRONZE (Raw Storage)                     │
│         Parquet / JSON sin modificar — particionado por fecha    │
│         MinIO (S3-compatible local) o AWS S3                     │
└────────────────────────┬────────────────────────────────────────┘
                         │ PySpark / pandas
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    CAPA SILVER (Curated)                         │
│    Delta Lake — schemas limpios, deduplicado, normalizado        │
│    Great Expectations — validaciones de calidad                  │
└────────────────────────┬────────────────────────────────────────┘
                         │ dbt / SQL
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                     CAPA GOLD (Analytics)                        │
│    DuckDB / PostgreSQL — modelos dimensionales (star schema)     │
│    Métricas: mora por segmento, spread de tasas, riesgo macro    │
└────────────────────────┬────────────────────────────────────────┘
                         │
              ┌──────────┴──────────┐
              ▼                     ▼
    FastAPI (REST API)       Grafana Dashboard
    /indicators/latam        Calidad + Métricas
    /credit-risk/summary     de negocio
```

**Stack tecnológico completo:**

```
Orquestación:    Apache Airflow 2.x
Procesamiento:   Python 3.11 + PySpark 3.x + pandas
Storage:         MinIO (S3 local) → Delta Lake
Transformación:  dbt-core + SQL
Calidad datos:   Great Expectations
Warehouse:       DuckDB (local) / BigQuery (cloud)
API:             FastAPI + uvicorn
Monitoreo:       Prometheus + Grafana
Contenedores:    Docker + Docker Compose
CI/CD:           GitHub Actions
Linting/Tests:   pytest + ruff + pre-commit
Versionado:      Git + DVC (data version control)
```

---

## 4. Estructura del Repositorio

```
finflow/
├── .github/
│   └── workflows/
│       ├── ci.yml                # Tests en cada PR
│       └── deploy.yml            # Deploy a cloud (opcional)
├── airflow/
│   ├── dags/
│   │   ├── fred_ingestion_dag.py
│   │   ├── worldbank_ingestion_dag.py
│   │   ├── bis_ingestion_dag.py
│   │   └── gold_layer_dag.py
│   └── plugins/
├── src/
│   ├── ingestion/
│   │   ├── fred_client.py        # Cliente FRED API
│   │   ├── worldbank_client.py   # Cliente World Bank API
│   │   └── bis_loader.py        # Loader BIS CSV
│   ├── bronze/
│   │   └── raw_loader.py        # Escribe a Bronze (Parquet particionado)
│   ├── silver/
│   │   ├── cleaner.py           # Limpieza y normalización con PySpark
│   │   └── delta_writer.py      # Escribe Delta Lake
│   ├── gold/
│   │   └── mart_builder.py      # Modelos dimensionales
│   └── api/
│       ├── main.py              # FastAPI app
│       ├── routers/
│       │   ├── indicators.py
│       │   └── credit_risk.py
│       └── schemas.py
├── dbt/
│   ├── models/
│   │   ├── staging/             # Silver → staging limpio
│   │   ├── intermediate/        # Joins y cálculos
│   │   └── marts/               # Gold — métricas de negocio
│   │       ├── fct_credit_indicators.sql
│   │       ├── fct_macro_latam.sql
│   │       └── dim_countries.sql
│   └── tests/
├── great_expectations/
│   └── expectations/
│       ├── fred_suite.json
│       └── worldbank_suite.json
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/
│       └── dashboards/
│           └── finflow_overview.json
├── tests/
│   ├── unit/
│   │   ├── test_fred_client.py
│   │   └── test_cleaner.py
│   └── integration/
│       └── test_pipeline_e2e.py
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── pyproject.toml
└── README.md
```

---

## 5. Fases de Desarrollo (Roadmap de 8 semanas)

### FASE 1 — Fundamentos & Bronze Layer (Semana 1-2)

**Objetivo:** El proyecto corre en Docker, ingiere datos reales y los guarda en Bronze.

**Tareas:**
1. Configurar repositorio en GitHub con estructura de carpetas
2. `docker-compose.yml` con: Airflow, MinIO, PostgreSQL (metadatos Airflow)
3. Implementar `fred_client.py`:
   - Conectar a FRED API (key gratuita en fred.stlouisfed.org)
   - Descargar series: FEDFUNDS, DRCCLACBS, TOTALSL, USREC
   - Guardar como Parquet particionado: `bronze/fred/year=2024/month=01/data.parquet`
4. Implementar `worldbank_client.py`:
   - Usar librería `wbdata` o requests directos
   - Descargar indicadores de Colombia, México, Brasil, Perú
5. Implementar `bis_loader.py`:
   - Descargar CSV de BIS automáticamente
   - Parsear y guardar en Bronze
6. Crear primer DAG en Airflow (`fred_ingestion_dag.py`):
   - Scheduling diario
   - Task de descarga → Task de validación → Task de escritura Bronze
   - Reintentos configurados (3 reintentos, 5 min entre intentos)
7. Tests unitarios básicos con pytest

**Entregable:** `docker-compose up` → Airflow ejecuta DAGs → Bronze tiene datos reales.

---

### FASE 2 — Silver Layer con PySpark & Delta Lake (Semana 3-4)

**Objetivo:** Transformar datos crudos en datasets limpios y confiables.

**Tareas:**
1. Configurar PySpark con Delta Lake:
   ```python
   from pyspark.sql import SparkSession
   spark = SparkSession.builder \
       .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0") \
       .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
       .getOrCreate()
   ```
2. `cleaner.py` — transformaciones Silver:
   - Castear tipos correctamente (fechas, floats, strings)
   - Eliminar duplicados con ventana temporal
   - Imputar nulos con estrategia documentada
   - Estandarizar nombres de columnas (snake_case)
   - Añadir columnas de auditoría: `ingestion_ts`, `source_system`, `batch_id`
3. Escribir Silver en formato Delta Lake (soporta ACID, time travel)
4. Implementar **Great Expectations**:
   - Suite para FRED: tasas entre -5% y 30%, fechas continuas, sin nulos en columnas clave
   - Suite para World Bank: países válidos, indicadores en rangos esperados
   - Generar reporte HTML de calidad automáticamente
5. Añadir DAG Silver al Airflow (depende del DAG Bronze exitoso)

**Entregable:** Delta tables validadas, reporte de calidad en HTML, lineage documentado.

---

### FASE 3 — Gold Layer con dbt & Star Schema (Semana 5)

**Objetivo:** Modelos analíticos listos para consumo por analistas y dashboards.

**Modelos dbt a crear:**

`fct_credit_indicators.sql` — Indicadores de crédito por país/período:
```sql
SELECT
    d.country_name,
    d.region,
    f.observation_date,
    f.credit_to_gdp_pct,
    f.delinquency_rate,
    f.consumer_credit_outstanding_usd,
    LAG(f.delinquency_rate, 12) OVER (
        PARTITION BY d.country_code 
        ORDER BY f.observation_date
    ) AS delinquency_rate_1y_ago,
    f.delinquency_rate - LAG(f.delinquency_rate, 12) OVER (
        PARTITION BY d.country_code 
        ORDER BY f.observation_date
    ) AS yoy_change
FROM {{ ref('stg_credit_data') }} f
JOIN {{ ref('dim_countries') }} d ON f.country_code = d.country_code
```

`fct_macro_latam.sql` — Panel macro de LATAM:
- PIB, inflación, tipo de cambio, tasa de referencia
- Ventanas temporales: MoM, QoQ, YoY
- Alertas cuando indicadores salen de rangos históricos (±2σ)

`dim_countries.sql` — Dimensión de países:
- Códigos ISO, región, grupo de ingreso (World Bank), moneda

**Tareas adicionales:**
1. Configurar dbt con DuckDB (gratis, sin servidor)
2. Añadir tests dbt: `not_null`, `unique`, `accepted_values`, `relationships`
3. Generar documentación dbt (`dbt docs generate`)

**Entregable:** `dbt run && dbt test` pasa 100%, documentación publicable.

---

### FASE 4 — API REST con FastAPI (Semana 6)

**Objetivo:** Exponer los datos Gold via API profesional (como hacen fintechs como Yuno).

**Endpoints a implementar:**

```
GET /health                          → Status del servicio
GET /v1/indicators/latam             → Indicadores macro LATAM actuales
GET /v1/indicators/{country}/history → Serie histórica por país
GET /v1/credit-risk/summary          → Resumen de riesgo crediticio
GET /v1/credit-risk/delinquency      → Tasas de mora actuales y tendencia
GET /v1/rates/spread                 → Spread entre tasas de referencia
GET /v1/metrics/data-quality         → Calidad del último batch (para monitoring)
```

**Características de la API:**
- Autenticación con API Key (header `X-API-Key`)
- Rate limiting (slowapi)
- Paginación estándar (`limit`, `offset`, `cursor`)
- Respuestas con esquemas Pydantic
- Documentación Swagger automática en `/docs`
- Cache con Redis para queries frecuentes (TTL 1h)
- Versionado de API (`/v1/`)

**Ejemplo de respuesta:**
```json
{
  "status": "success",
  "data": {
    "country": "CO",
    "indicator": "delinquency_rate",
    "current_value": 4.23,
    "unit": "percent",
    "as_of_date": "2024-10-01",
    "yoy_change": +0.87,
    "trend": "increasing",
    "historical": [...]
  },
  "metadata": {
    "source": "FRED + World Bank",
    "last_updated": "2024-11-15T08:30:00Z"
  }
}
```

---

### FASE 5 — Monitoring, CI/CD y Documentación (Semana 7-8)

**Monitoring con Prometheus + Grafana:**
- Métricas del pipeline: registros procesados, errores, latencia por capa
- Métricas de calidad: % de registros que pasan validaciones
- Alertas: si un DAG falla 2 veces seguidas → notificación
- Dashboard con: frescura de datos, cobertura temporal, anomalías detectadas

**GitHub Actions CI/CD (`.github/workflows/ci.yml`):**
```yaml
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Set up Python
        uses: actions/setup-python@v4
        with: { python-version: '3.11' }
      - name: Install dependencies
        run: pip install -r requirements.txt
      - name: Lint with ruff
        run: ruff check src/ tests/
      - name: Run unit tests
        run: pytest tests/unit/ -v --cov=src
      - name: Run dbt tests
        run: cd dbt && dbt test
      - name: Build Docker image
        run: docker build -t finflow:${{ github.sha }} .
```

**Documentación:**
- `README.md` completo con arquitectura, instrucciones de instalación, screenshots
- Diagrama de arquitectura en Mermaid (se renderiza en GitHub)
- Decisiones de diseño en `docs/ADR/` (Architecture Decision Records)
- Lineage de datos documentado en dbt

---

## 6. Elementos que maximizan el impacto en entrevistas

### Para Scotiabank / Banca tradicional:
- Enfatizar los datos de **riesgo crediticio** (mora, delinquency rates)
- Mostrar **calidad de datos** con Great Expectations (los bancos son obsesivos con esto)
- El **star schema** demuestra que entiendes modelado dimensional

### Para Yuno / Fintechs de pagos:
- El endpoint `/v1/rates/spread` simula un caso de uso real de Yuno (pagos cross-border)
- El dataset de Exchange Rates conecta directamente con su negocio
- La **FastAPI** demuestra que puedes construir productos de datos, no solo pipelines

### Para Experian / Bureaus de crédito:
- Los modelos de **delinquency** y crédito al consumo son exactamente su dominio
- Great Expectations = cultura de datos que valoran mucho

### Para consultoras Azure/Databricks:
- El código PySpark es directamente portable a Databricks
- La arquitectura medallion Bronze/Silver/Gold es el estándar de Databricks
- Delta Lake es el mismo formato que usan en producción

---

## 7. Cómo presentarlo en tu portafolio

### README.md — Estructura recomendada:
1. Badge de CI/CD (pasa o falla) — lo primero que ven
2. GIF o screenshot del dashboard Grafana corriendo
3. Diagrama de arquitectura (Mermaid)
4. "Business Problem" — explica qué pregunta de negocio resuelves
5. Demo de la API (`curl` o Swagger screenshot)
6. Stack tecnológico con íconos
7. Instrucciones: `git clone` → `docker-compose up` → funciona

### Métricas para mencionar en entrevistas:
- "El pipeline procesa X registros diarios de 3 fuentes distintas"
- "La capa Silver tiene 15 validaciones de calidad automáticas"
- "La API tiene latencia promedio de <100ms con cache"
- "El pipeline completo corre en menos de 5 minutos"

### Extensiones opcionales (bonus points):
- Añadir streaming simulado con Kafka (reemplaza batch por micro-batch)
- Deploy en AWS Free Tier con Terraform (infraestructura como código)
- Añadir MLflow para trackear un modelo de scoring crediticio simple
- Conectar con Microsoft Fabric o Databricks Community Edition

---

## 8. Orden de aprendizaje si hay gaps

Si alguna tecnología es nueva para ti, este es el orden de prioridad basado en frecuencia en ofertas:

1. **Python + pandas** (base de todo) — 1 semana si hay gaps
2. **SQL avanzado** (window functions, CTEs) — practicar en dbt
3. **Apache Airflow** — tutorial oficial + curso gratuito de Marc Lamberti
4. **Docker + Docker Compose** — esencial para correr el proyecto localmente
5. **PySpark** — empezar con DataFrames, luego optimización
6. **Delta Lake** — leer la documentación de Databricks (es excelente)
7. **dbt** — curso gratuito de dbt Learn (dbtlearn.com)
8. **Great Expectations** — documentación oficial
9. **FastAPI** — tutorial oficial (30 min, muy directo)
10. **GitHub Actions** — copiar el workflow de arriba y adaptarlo

---

## 9. Recursos de referencia

- **Datos FRED:** https://fred.stlouisfed.org/docs/api/fred/
- **Datos World Bank:** https://datahelpdesk.worldbank.org/
- **Datos BIS:** https://www.bis.org/statistics/full_data_sets.htm
- **Delta Lake docs:** https://docs.delta.io/
- **dbt Learn (gratis):** https://learn.getdbt.com/
- **Airflow docs:** https://airflow.apache.org/docs/
- **Great Expectations:** https://docs.greatexpectations.io/
- **FastAPI:** https://fastapi.tiangolo.com/
- **Awesome Public Datasets:** https://github.com/awesomedata/awesome-public-datasets

---

*Proyecto diseñado para posicionarse como Data Engineer Junior/Mid en banca y fintech — Colombia & LATAM, 2025-2026*
