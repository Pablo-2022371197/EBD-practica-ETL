import os
import re
import pandas as pd
from sqlalchemy import create_engine


def run_ingestion():
    """
    Pipeline de Extracción, Limpieza y Carga (ELT - Fase Staging).
    Lee el dataset de e-commerce, aplica limpieza tipográfica con Regex
    y lo carga en la tabla de staging de PostgreSQL por bloques (chunks).
    """

    # -------------------------------------------------------------------------
    # 1. Ruta del dataset dentro del contenedor de Airflow
    # -------------------------------------------------------------------------
    csv_path = '/opt/airflow/data/data.csv'

    if not os.path.exists(csv_path):
        raise FileNotFoundError(
            f"El dataset no se encuentra en la ruta esperada: {csv_path}\n"
            "Asegúrate de haber colocado el archivo en la carpeta ./data/"
        )

    print("Iniciando la lectura del dataset transaccional...")
    # ISO-8859-1 es la codificación estándar de este dataset de Kaggle
    df = pd.read_csv(csv_path, encoding='ISO-8859-1')
    print(f"Registros cargados en memoria: {len(df):,}")

    # -------------------------------------------------------------------------
    # 2. Reglas de Limpieza Tipográfica con Expresiones Regulares (Regex)
    # -------------------------------------------------------------------------
    print("Aplicando reglas de limpieza tipográfica en memoria...")

    # REGLA 1: Remover caracteres especiales corruptos en la descripción
    # Solo se permiten letras, números, espacios y guiones
    def clean_special_chars(text):
        if pd.isna(text):
            return "SIN_DESCRIPCION"
        cleaned = re.sub(r'[^a-zA-Z0-9\s\-]', '', str(text))
        return cleaned

    df['Description'] = df['Description'].apply(clean_special_chars)

    # REGLA 2: Estandarización de espaciados (trimming interno y externo)
    # Sustituye múltiples espacios consecutivos por uno solo
    def normalize_spacing(text):
        if pd.isna(text):
            return text
        return re.sub(r'\s+', ' ', str(text)).strip()

    df['Description'] = df['Description'].apply(normalize_spacing)

    # Normalizar también CustomerID si existe la columna
    if 'CustomerID' in df.columns:
        df['CustomerID'] = df['CustomerID'].astype(str).str.strip()

    # REGLA 3: Validación estructural de números de factura (InvoiceNo)
    # Formato válido: 6 dígitos, opcionalmente precedidos de 'C' (devolución)
    def validate_invoice_format(invoice):
        inv_str = str(invoice).strip()
        if re.match(r'^C?\d{6}$', inv_str):
            return inv_str
        return "INVALID_INVOICE"

    df['InvoiceNo'] = df['InvoiceNo'].apply(validate_invoice_format)
    print("Limpieza tipográfica completada.")

    # -------------------------------------------------------------------------
    # 3. Configuración del motor de conexión a PostgreSQL
    # -------------------------------------------------------------------------
    DB_USER     = "uteq_user"
    DB_PASSWORD = "uteq_password"
    DB_DB       = "dw_analytics"
    DB_PORT     = "5432"

    # =========================================================================
    # IMPORTANTE: Cambiar DB_HOST según la alternativa de PostgreSQL elegida:
    #   Alternativa A (PostgreSQL local en la PC): "host.docker.internal"
    #   Alternativa B (PostgreSQL en Docker):      "postgres_staging"
    # =========================================================================
    DB_HOST = "host.docker.internal"

    conn_str = (
        f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}"
        f"@{DB_HOST}:{DB_PORT}/{DB_DB}"
    )
    engine = create_engine(conn_str)
    print(f"Conexión configurada hacia: {DB_HOST}:{DB_PORT}/{DB_DB}")

    # -------------------------------------------------------------------------
    # 4. Ingesta masiva optimizada por Chunks (bloques de 10,000 registros)
    # -------------------------------------------------------------------------
    print("Cargando datos al esquema de transición (Staging)...")
    df.to_sql(
        name='stg_ecommerce_sales',  # Nombre de la tabla en PostgreSQL
        con=engine,
        if_exists='replace',         # Sobrescribe la tabla en cada corrida
        index=False,                 # No incluir el índice de Pandas
        chunksize=10000,             # Insertar en bloques de 10,000 filas
        method='multi'               # Inserción grupal optimizada
    )
    print(f"¡Ingesta finalizada con éxito! {len(df):,} registros cargados en 'stg_ecommerce_sales'.")


# Permite ejecutar el script directamente para pruebas fuera de Airflow
if __name__ == "__main__":
    run_ingestion()
