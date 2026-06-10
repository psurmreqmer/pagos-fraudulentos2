import os
import io
import warnings
from datetime import datetime
import pandas as pd
import boto3
import mysql.connector
from dotenv import load_dotenv

# Silenciar advertencias de pandas para mantener la consola limpia
warnings.filterwarnings("ignore", category=UserWarning)

print("Cargando configuración del archivo .env...")
load_dotenv()

# Configuración AWS S3 y RDS
session = boto3.session.Session(
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    aws_session_token=os.getenv("AWS_SESSION_TOKEN"),
    region_name=os.getenv("AWS_DEFAULT_REGION")
)
s3_client = session.client('s3')
rds_client = session.client('rds')

AWS_BUCKET = os.getenv("AWS_S3_BUCKET_NAME", "pagos-fraudulentos").strip()
DB_INSTANCE_ID = os.getenv("DB_INSTANCE_ID")
RDS_USER = os.getenv("DB_USER")
RDS_PASSWORD = os.getenv("DB_PASSWORD")
RDS_DB = os.getenv("DB_NAME")

def obtener_endpoint_rds():
    print("Consultando instancia RDS...")
    info = rds_client.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE_ID)
    return info['DBInstances'][0]['Endpoint']['Address']

try:
    # Paso 1: Lectura de datos desde S3 (Gold)
    ahora = datetime.now()
    year = ahora.strftime("%Y")
    month = ahora.strftime("%m")
    day = ahora.strftime("%d")

    s3_gold_key = f"gold/year={year}/month={month}/day={day}/fraud_alerts.json"
    print(f"Leyendo capa Gold desde S3: {s3_gold_key}")
    
    archivo_s3 = s3_client.get_object(Bucket=AWS_BUCKET, Key=s3_gold_key)
    df_gold = pd.read_json(io.BytesIO(archivo_s3['Body'].read()))
    print(f"Capa Gold cargada: {len(df_gold)} alertas.")

    # Paso 2: Lectura de datos desde RDS (Silver)
    RDS_HOST = obtener_endpoint_rds()
    print(f"Endpoint detectado: {RDS_HOST}")
    print("Conectando a RDS MariaDB para extraer la capa Silver...")
    config_db = {
        "user": RDS_USER,
        "password": RDS_PASSWORD,
        "host": RDS_HOST,
        "database": RDS_DB,
        "ssl_disabled": False
    }
    cnx = mysql.connector.connect(**config_db)
    
    query = "SELECT * FROM silver_payments;"
    df_silver = pd.read_sql(query, con=cnx)
    cnx.close()
    print(f"Capa Silver cargada: {len(df_silver)} registros.")

    # Paso 3: Limpieza y normalización
    print("Ejecutando limpieza y normalización de datos...")

    df_gold.columns = [c.lower() for c in df_gold.columns]
    df_silver.columns = [c.lower() for c in df_silver.columns]

    # 1. payment_id: Eliminar espacios y parsear a string
    for df in [df_gold, df_silver]:
        if 'payment_id' in df.columns:
            df['payment_id'] = df['payment_id'].astype(str).str.strip()

    # 2. card_id: Eliminar espacios y unificar a mayúsculas
    for df in [df_gold, df_silver]:
        if 'card_id' in df.columns:
            df['card_id'] = df['card_id'].astype(str).str.strip().str.upper()

    # 3. amount: Parsear a float, descartar negativos o nulos
    for df in [df_gold, df_silver]:
        if 'amount' in df.columns:
            df['amount'] = pd.to_numeric(df['amount'], errors='coerce')
            df.dropna(subset=['amount'], inplace=True)
            df = df[df['amount'] >= 0]

    # 4. event_time: Parsear a timestamp (formato ISO)
    for df in [df_gold, df_silver]:
        if 'event_time' in df.columns:
            df['event_time'] = pd.to_datetime(df['event_time'], errors='coerce')

    # 5. country: Normalización de códigos a formato estándar
    def normalizar_pais(pais):
        if not pais: return "UNKNOWN"
        pais_str = str(pais).strip().upper()
        if "ESPA" in pais_str or pais_str == "ES":
            return "ES"
        return pais_str

    for df in [df_gold, df_silver]:
        if 'country' in df.columns:
            df['country'] = df['country'].apply(normalizar_pais)

    # 6. status: Normalizar a minúsculas
    for df in [df_gold, df_silver]:
        if 'status' in df.columns:
            df['status'] = df['status'].astype(str).str.strip().str.lower()

    # 7. Deduplicación por payment_id
    df_gold.drop_duplicates(subset=['payment_id'], inplace=True)
    df_silver.drop_duplicates(subset=['payment_id'], inplace=True)

    # Paso 4: Unión de datasets (Join)
    print("Uniendo datasets mediante 'payment_id'...")
    df_consolidado = pd.merge(df_silver, df_gold, on="payment_id", how="left", suffixes=('_silver', '_gold'))

    # Paso 5: Manejo de valores nulos post-join
    # risk_score: Asignación por defecto a 0.0 si no proviene de Gold
    if 'risk_score' in df_consolidado.columns:
        df_consolidado['risk_score'] = df_consolidado['risk_score'].fillna(0.0)
    else:
        df_consolidado['risk_score'] = 0.0

    # tx_last_5m_silver, distinct_merchants_10m: Relleno con 0 para nulos
    for col in ['tx_last_5m_silver', 'distinct_merchants_10m']:
        if col in df_consolidado.columns:
            df_consolidado[col] = df_consolidado[col].fillna(0).astype(int)

    # Eliminación de registros con nulos en campos críticos
    df_consolidado.dropna(subset=['amount_silver', 'card_id_silver'], inplace=True, how='any')

    # Paso 6: Aplicación de filtros analíticos
    print("Aplicando filtros de seguridad...")
    
    # Filtro A: Riesgo Alto (Score >= 70)
    filtro_riesgo = df_consolidado['risk_score'] >= 70
    
    # Filtro B: Frecuencia transaccional sospechosa
    filtro_frecuencia = df_consolidado['tx_last_5m_silver'] > 3
    
    # Filtro C: Geografía sospechosa (Operaciones fuera de 'ES')
    filtro_geografia = df_consolidado['country'] != 'ES'

    # Aplicación de filtros mediante operador OR
    df_filtrado = df_consolidado[filtro_riesgo | filtro_frecuencia | filtro_geografia].copy()
    print(f"Registros sospechosos detectados: {len(df_filtrado)}")

    # Parseo de event_time a string para compatibilidad de serialización
    if 'event_time' in df_filtrado.columns:
        df_filtrado['event_time'] = df_filtrado['event_time'].astype(str)

    # Paso 7: Exportación de resultados a S3
    s3_destino_key = "analytics/consolidated_payments_analytics.json"
    print(f"Guardando registros filtrados en S3: {s3_destino_key}")

    # Serialización en formato JSON Lines para compatibilidad con AWS Athena
    json_lines = df_filtrado.to_json(orient="records", lines=True, date_format="iso")

    s3_client.put_object(
        Bucket=AWS_BUCKET,
        Key=s3_destino_key,
        Body=json_lines,
        ContentType="application/json"
    )

    print("\nProceso ELT completado con éxito.")
    print("Archivo consolidado disponible en S3 para análisis en Athena.")

except Exception as e:
    print(f"\nError en el proceso ELT: {str(e)}")