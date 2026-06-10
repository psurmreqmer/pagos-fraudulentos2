import argparse
from neo4j import GraphDatabase

# 1. Recoger el nombre del grafo que nos manda Airflow
parser = argparse.ArgumentParser()
parser.add_argument("--grafo")
args = parser.parse_args()

# 2. Credenciales de Neo4j
URI = "neo4j://neo4j:7687"
AUTH = ("neo4j", "admin123")

# 3. La consulta Cypher para cargar el CSV
def cargar_datos(tx, grafo_nombre):
    query = f"""
    LOAD CSV WITH HEADERS FROM 'file:///nodos_{grafo_nombre}.csv' AS row
    MERGE (c:Card {{id: row.card_id}})
    MERGE (m:Merchant {{id: row.merchant_id}})
    MERGE (c)-[:PAGO_A {{amount: toFloat(row.amount), status: row.status}}]->(m)
    """
    tx.run(query)

print(f"Iniciando carga en Neo4j para el grafo: {args.grafo}...")

# 4. Ejecutar la conexión y la carga
try:
    with GraphDatabase.driver(URI, auth=AUTH) as driver:
        with driver.session() as session:
            session.execute_write(cargar_datos, args.grafo)
    print("Carga en Neo4j completada con éxito")
except Exception as e:
    print(f"Error al cargar en Neo4j: {e}")