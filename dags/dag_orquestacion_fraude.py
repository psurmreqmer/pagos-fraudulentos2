from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.models.param import Param

# 1. Definición del DAG y sus parámetros bajo demanda
with DAG(
    dag_id="orquestacion_medallion_a_neo4j",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Configurado como None para ejecutarse SOLO manualmente
    catchup=False,
    doc_md="""
    ### DAG de Orquestación de Fraude Financiero
    Este DAG ejecuta tareas de mantenimiento en el Data Lakehouse y exporta los datos hacia la base de datos de grafos Neo4j.
    """,
    params={
        "tabla_origen": Param(
            default="local.db.silver_payments", 
            type="string", 
            description="Tabla Iceberg de la que se extraerán los datos para el grafo."
        ),
        "fecha_inicio": Param(
            default="2026-05-15 00:00:00", 
            type="string", 
            description="Rango temporal: Fecha de inicio (YYYY-MM-DD HH:MM:SS)"
        ),
        "fecha_fin": Param(
            default="2026-05-17 23:59:59", 
            type="string", 
            description="Rango temporal: Fecha de fin (YYYY-MM-DD HH:MM:SS)"
        ),
        "nombre_grafo": Param(
            default="GrafoFraudePagos", 
            type="string", 
            description="Nombre del grafo identificativo para la exportación."
        ),
    }
) as dag:

    # TASK 1: Compactar la tabla Iceberg (Evitar el problema de "Small Files" típico de streaming)
    # Se ejecuta un comando SQL de Iceberg mediante Spark para reorganizar los archivos Parquet
# 1. COMPACTAR TABLA ICEBERG
    compactar_tabla = BashOperator(
        task_id="compactar_tabla_iceberg",
        bash_command="""
        docker exec -i spark-notebook spark-sql \
            --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,org.apache.iceberg:iceberg-aws-bundle:1.4.3 \
            --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
            --conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog \
            --conf spark.sql.catalog.local.type=rest \
            --conf spark.sql.catalog.local.uri=http://iceberg-rest:8181 \
            --conf spark.sql.catalog.local.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
            --conf spark.sql.catalog.local.warehouse=s3://warehouse/ \
            --conf spark.sql.catalog.local.s3.endpoint=http://minio:9000 \
            --conf spark.sql.catalog.local.s3.path-style-access=true \
            -e "CALL local.system.rewrite_data_files(table => '{{ params.tabla_origen }}');"
        """
    )

    # TASK 2: Generar Dataset para Grafo y Exportar a CSV/Parquet listo para Neo4j
    # Lanza un script de Spark pasándole los parámetros temporales y de origen
    generar_y_exportar_dataset = BashOperator(
        task_id="generar_y_exportar_dataset_grafo",
        bash_command="""
        docker exec -i spark-notebook spark-submit \
            --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,org.apache.iceberg:iceberg-aws-bundle:1.4.3 \
            /home/jovyan/work/scripts/exportar_a_grafo.py \
            --tabla "{{ params.tabla_origen }}" \
            --inicio "{{ params.fecha_inicio }}" \
            --fin "{{ params.fecha_fin }}" \
            --grafo "{{ params.nombre_grafo }}"
        """
    )

    # TASK 3: Lanzar el proceso de carga masiva en Neo4j
    # Este script lee los archivos generados en el paso anterior e interactúa con el puerto de Neo4j
    cargar_en_neo4j = BashOperator(
        task_id="lanzar_carga_neo4j",
        bash_command="""
        docker exec -i spark-notebook python /home/jovyan/work/scripts/cargar_neo4j.py \
            --grafo "{{ params.nombre_grafo }}"
        """
    )

    # 2. Flujo de dependencias secuencial
    compactar_tabla >> generar_y_exportar_dataset >> cargar_en_neo4j