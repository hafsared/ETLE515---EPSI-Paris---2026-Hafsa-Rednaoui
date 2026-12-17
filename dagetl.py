
import csv
import io
from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


PAYS_AUTORISES = ["FR", "DE", "GB", "ES", "IT", "BE"]


def lire_reponse(response):
    return response.text


def transform_data(ti):
    contenu_csv = ti.xcom_pull(task_ids="extract_csv")

    totaux = {pays: 0 for pays in PAYS_AUTORISES}

    lecteur = csv.DictReader(io.StringIO(contenu_csv))

    for ligne in lecteur:
        pays = ligne["country"]
        packet_size = int(ligne["packet_size"])

        if pays in PAYS_AUTORISES:
            totaux[pays] += packet_size

    print("Résultats de la transformation :", totaux)

    return totaux


def load_data(ti):
    totaux = ti.xcom_pull(task_ids="transform_data")

    hook = PostgresHook(postgres_conn_id="postgres_dw")
    connexion = hook.get_conn()
    curseur = connexion.cursor()

    try:
        curseur.execute("""
            CREATE TABLE IF NOT EXISTS dim_pays (
                id_pays SERIAL PRIMARY KEY,
                code_pays VARCHAR(2) UNIQUE NOT NULL
            )
        """)

        curseur.execute("""
            CREATE TABLE IF NOT EXISTS dim_mesure (
                id_mesure SERIAL PRIMARY KEY,
                nom_mesure VARCHAR(50) UNIQUE NOT NULL
            )
        """)

        curseur.execute("""
            CREATE TABLE IF NOT EXISTS fact_packet_size (
                id_fact SERIAL PRIMARY KEY,
                id_pays INT REFERENCES dim_pays(id_pays),
                id_mesure INT REFERENCES dim_mesure(id_mesure),
                total_packet_size BIGINT NOT NULL,
                UNIQUE (id_pays, id_mesure)
            )
        """)

        for pays in PAYS_AUTORISES:
            curseur.execute("""
                INSERT INTO dim_pays (code_pays)
                VALUES (%s)
                ON CONFLICT (code_pays) DO NOTHING
            """, (pays,))

        curseur.execute("""
            INSERT INTO dim_mesure (nom_mesure)
            VALUES (%s)
            ON CONFLICT (nom_mesure) DO NOTHING
        """, ("packet_size",))

        curseur.execute("""
            SELECT id_mesure
            FROM dim_mesure
            WHERE nom_mesure = %s
        """, ("packet_size",))

        id_mesure = curseur.fetchone()[0]

        for pays, total in totaux.items():
            curseur.execute("""
                SELECT id_pays
                FROM dim_pays
                WHERE code_pays = %s
            """, (pays,))

            id_pays = curseur.fetchone()[0]

            curseur.execute("""
                INSERT INTO fact_packet_size
                    (id_pays, id_mesure, total_packet_size)
                VALUES (%s, %s, %s)
                ON CONFLICT (id_pays, id_mesure)
                DO UPDATE SET total_packet_size = EXCLUDED.total_packet_size
            """, (id_pays, id_mesure, total))

        connexion.commit()
        print("Chargement terminé dans PostgreSQL.")

    except Exception:
        connexion.rollback()
        raise

    finally:
        curseur.close()
        connexion.close()


# Définition du DAG
with DAG(
    dag_id="dagetl",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["ETL", "examen"]
) as dag:

        # Tâche 1 : extraction HTTP
    extract_csv = HttpOperator(
        task_id="extract_csv",
        http_conn_id="http_source",
        endpoint="/data.csv",
        method="GET",
        response_filter=lire_reponse
    )

    # Tâche 2 : transformation
    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )

    # Tâche 3 : chargement
    load = PythonOperator(
        task_id="load_data",
        python_callable=load_data
    )

    extract_csv >> transform >> load