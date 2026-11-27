"""Crear solo la base opcional si no existe; nunca borrar ni reinicializar datos."""
import psycopg2
conn=psycopg2.connect(dbname='postgres')
conn.autocommit=True
try:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname='airflow_secop'")
        if not cur.fetchone():
            cur.execute('CREATE DATABASE airflow_secop OWNER pipeline')
finally:
    conn.close()
print('Base de metadatos Airflow disponible')
