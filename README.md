# Práctica 2 - Fase 1: Pipeline ELT con Airflow y PostgreSQL

## Requisitos previos
- Docker Desktop instalado y en ejecución
- Archivo `ecommerce_data.csv` descargado de Kaggle y colocado en `./data/`
- (Solo Alternativa A) PostgreSQL instalado localmente y configurado con `docs/setup_db.sql`

## Pasos para ejecutar

### 1. Levanta los contenedores
```bash
docker compose up -d
```

### 2. Obtén la contraseña de Airflow
```bash
docker logs airflow_local 2>&1 | grep "standalone"
```

### 3. Accede a la interfaz web de Airflow
Abre tu navegador en: http://localhost:8080  
Usuario: `admin` | Contraseña: (la obtenida en el paso anterior)

### 4. Activa y ejecuta el DAG
- Busca el DAG `elt_ecommerce_pipeline`
- Activa el interruptor (toggle) para habilitarlo
- Haz clic en el botón **Trigger DAG** (ícono ▶) para ejecutarlo

### 5. Valida los datos en PostgreSQL
Conéctate a la base de datos `dw_analytics` y verifica:
```sql
SELECT COUNT(*) FROM stg_ecommerce_sales;
SELECT * FROM stg_ecommerce_sales LIMIT 10;
```

## Entregables para GitHub
- `docker-compose.yml`
- `scripts/ingestion.py`
- `dags/elt_pipeline.py`
- `docs/evidencia_airflow.png` ← Captura de pantalla de la tarea en verde en Airflow
