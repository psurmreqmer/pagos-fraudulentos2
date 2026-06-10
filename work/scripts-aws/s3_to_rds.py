import os
import io
from datetime import datetime
import pandas as pd
import boto3
import mysql.connector
from mysql.connector import errorcode
from dotenv import load_dotenv

print("Cargando configuración del archivo .env...")
load_dotenv()

# Configuración de entorno AWS y S3
session = boto3.session.Session(
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    aws_session_token=os.getenv("AWS_SESSION_TOKEN"),
    region_name=os.getenv("AWS_DEFAULT_REGION")
)
rds_client = session.client('rds')
s3_client = session.client('s3')

AWS_BUCKET = os.getenv("AWS_S3_BUCKET_NAME", "pagos-fraudulentos").strip()
DB_INSTANCE_ID = os.getenv("DB_INSTANCE_ID")
RDS_USER = os.getenv("DB_USER")
RDS_PASSWORD = os.getenv("DB_PASSWORD")
RDS_DB = os.getenv("DB_NAME")

def obtener_endpoint_rds():
    print("Consultando a AWS por la instancia RDS...")
    info = rds_client.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE_ID)
    return info['DBInstances'][0]['Endpoint']['Address']

try:
    # Obtener el Endpoint de la instancia RDS
    RDS_HOST = obtener_endpoint_rds()
    print(f"Endpoint detectado: {RDS_HOST}")

    # Descargar la capa Silver desde S3
    ahora = datetime.now()
    year = ahora.strftime("%Y")
    month = ahora.strftime("%m")
    day = ahora.strftime("%d")

    aws_s3_key = f"silver/year={year}/month={month}/day={day}/silver_payments.json"
    print(f"Descargando capa Silver desde S3: {aws_s3_key}")

    archivo_s3 = s3_client.get_object(Bucket=AWS_BUCKET, Key=aws_s3_key)
    df_silver = pd.read_json(io.BytesIO(archivo_s3['Body'].read()))
    print(f"Registros descargados de Silver: {len(df_silver)}")

    # Normalizar columnas a minúsculas
    df_silver.columns = [c.lower() for c in df_silver.columns]

    # Conexión a MariaDB con SSL
    print("Conectando al servidor MariaDB mediante SSL...")
    config_conexion = {
        "user": RDS_USER,
        "password": RDS_PASSWORD,
        "host": RDS_HOST,
        "ssl_disabled": False  # Requerido por AWS
    }
    
    cnx = mysql.connector.connect(**config_conexion)
    cursor = cnx.cursor()

    print(f"Comprobando existencia de la base de datos '{RDS_DB}'...")
    try:
        # Uso de acentos graves para prevenir errores de sintaxis
        cursor.execute(f"USE `{RDS_DB}`")
    except mysql.connector.Error as err:
        if err.errno == errorcode.ER_BAD_DB_ERROR:
            print(f"La base de datos '{RDS_DB}' no existe. Procediendo a crearla...")
            cursor.execute(f"CREATE DATABASE `{RDS_DB}`")
            cursor.execute(f"USE `{RDS_DB}`")
        else:
            raise err

    # Creación de tabla
    print("Creando tabla 'silver_payments' si no existe...")
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS silver_payments (
            payment_id VARCHAR(100) PRIMARY KEY,
            event_time VARCHAR(50),
            customer_id VARCHAR(100),
            card_id VARCHAR(100),
            merchant_id VARCHAR(100),
            country VARCHAR(10),
            amount DECIMAL(10,2),
            status VARCHAR(20),
            tx_last_5m INT,
            distinct_merchants_10m INT
        );
    """)

    # Inserción de registros (REPLACE para evitar duplicados)
    print(f"Insertando {len(df_silver)} registros en 'silver_payments'...")
    
    # Conversión de NaN a None para compatibilidad SQL
    df_silver = df_silver.where(pd.notnull(df_silver), None)

    for _, fila in df_silver.iterrows():
        cursor.execute("""
            REPLACE INTO silver_payments (payment_id, event_time, customer_id, card_id, merchant_id, country, amount, status, tx_last_5m, distinct_merchants_10m)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            str(fila.get('payment_id')),
            str(fila.get('event_time')),
            str(fila.get('customer_id')),
            str(fila.get('card_id')),
            str(fila.get('merchant_id')),
            str(fila.get('country')),
            fila.get('amount'),
            str(fila.get('status')),
            fila.get('tx_last_5m'),
            fila.get('distinct_merchants_10m')
        ))

    cnx.commit()
    cursor.close()
    cnx.close()

    print("\nProceso completado: Datos de Silver guardados en RDS correctamente.")

except Exception as e:
    print(f"\nError en el proceso S3 a RDS: {str(e)}")