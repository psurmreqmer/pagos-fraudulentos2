import os
from datetime import datetime
import boto3
from dotenv import load_dotenv

print("Cargando configuración del archivo .env...")
load_dotenv()

# Configuración de credenciales y destino en AWS S3
AWS_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
AWS_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
AWS_SESSION_TOKEN = os.getenv("AWS_SESSION_TOKEN", "").strip()
AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1").strip()
AWS_BUCKET = os.getenv("AWS_S3_BUCKET_NAME", "pagos-fraudulentos").strip()

# Rutas locales de los archivos a exportar
archivos_a_subir = {
    "gold": "./work/alertas_gold_limpias.json",
    "silver": "./work/datos_silver_completos.json"
}

# Resolución dinámica de rutas (soporte para ejecución en directorio raíz o ./work)
for capa, ruta in archivos_a_subir.items():
    if not os.path.exists(ruta):
        ruta_alternativa = f"./{os.path.basename(ruta)}"
        if os.path.exists(ruta_alternativa):
            archivos_a_subir[capa] = ruta_alternativa
        else:
            print(f"ERROR: No se encuentra el archivo para la capa {capa.upper()} ({ruta}).")
            print("Asegúrate de haber ejecutado las celdas de exportación en tu Jupyter.")
            exit(1)

try:
    print("Conectando con Amazon AWS S3...")
    aws_session = boto3.Session(
        aws_access_key_id=AWS_ACCESS_KEY,
        aws_secret_access_key=AWS_SECRET_KEY,
        aws_session_token=AWS_SESSION_TOKEN,
        region_name=AWS_REGION
    )
    aws_s3_client = aws_session.client("s3")

    # Generación de particiones temporales (Año/Mes/Día)
    ahora = datetime.now()
    year = ahora.strftime("%Y")
    month = ahora.strftime("%m")
    day = ahora.strftime("%d")

    # Procesamiento y carga de archivos a S3
    for capa, ruta_local in archivos_a_subir.items():
        nombre_fichero = "fraud_alerts.json" if capa == "gold" else "silver_payments.json"
        
        # Estructura del path en S3
        aws_s3_key = f"{capa}/year={year}/month={month}/day={day}/{nombre_fichero}"
        
        print(f"\nProcesando capa {capa.upper()} desde: {ruta_local}")
        print(f"Destino estructurado para AWS S3: {aws_s3_key}")

        with open(ruta_local, "r", encoding="utf-8") as f:
            json_data = f.read()

        print(f"Subiendo fichero de la capa {capa.upper()} al bucket '{AWS_BUCKET}'...")
        aws_s3_client.put_object(
            Bucket=AWS_BUCKET,
            Key=aws_s3_key,
            Body=json_data,
            ContentType="application/json"
        )
        print(f"Capa {capa.upper()} subida correctamente.")

    print("\nArchivos Gold y Silver exportados a Amazon S3 exitosamente.")

except Exception as e:
    print(f"\nError crítico en la subida a AWS: {str(e)}")