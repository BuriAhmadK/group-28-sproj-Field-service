"""PostgreSQL connection settings shared by the pipeline's repositories."""
import os
import psycopg


def connect():
    connection = psycopg.connect(
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        port=int(os.getenv('POSTGRES_PORT', '5432')),
        dbname=os.getenv('POSTGRES_DB', 'telemetry_db'),
        user=os.getenv('POSTGRES_USER', 'telemetry'),
        password=os.getenv('POSTGRES_PASSWORD', 'local_demo_password'),
        connect_timeout=5,
    )
    connection.execute("SET TIME ZONE 'UTC'")
    return connection
