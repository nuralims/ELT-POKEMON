from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
from sqlalchemy import create_engine
import pandas as pd
import logging
import os
import requests
from typing import List, Dict
from dotenv import load_dotenv
load_dotenv("/opt/airflow/.env")


default_args = {
    "owner": "your name",
    "start_date": datetime(2025, 11, 13),
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": "your.email@example.com",
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

def postgres_connect():
    try:
        pg_hook = PostgresHook(postgres_conn_id='pokemon_db')
        engine = create_engine(pg_hook.get_uri())
        logging.info("Successfully connected to Postgres")
        return engine
    except Exception as e:
        logging.error(f"Error connecting to Postgres: {e}")

def fetch_pokemon(pokemon_id: int) -> dict:
    try:
        url = f"{os.getenv('BASE_URL')}/{pokemon_id}"
        logging.info(f"Fetching data for Pokemon ID: {pokemon_id} from {url}")
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return resp.json()
    except requests.RequestException as e:
        logging.error(f"Error fetching Pokemon ID {pokemon_id}: {e}")
        return {}
def extract_pokemon_range(start_id: int, end_id: int):
    try:
        pokemon_rows = []
        type_rows = []
        ability_rows = []
        stat_rows = []

        for pid in range(start_id, end_id + 1):
            data = fetch_pokemon(pid)

            pokemon_rows.append({
                "pokemon_id": pid,
                "pokemon_name": data["name"],
                "base_experience": data.get("base_experience"),
                "height": data.get("height"),
                "weight": data.get("weight"),
                "is_default": data.get("is_default"),
            })

            for t in data.get("types", []):
                type_rows.append({
                    "pokemon_id": pid,
                    "slot": t["slot"],
                    "type_name": t["type"]["name"],
                    "type_url": t["type"]["url"],
                })

            for a in data.get("abilities", []):
                ability_rows.append({
                    "pokemon_id": pid,
                    "slot": a["slot"],
                    "is_hidden": a["is_hidden"],
                    "ability_name": a["ability"]["name"],
                    "ability_url": a["ability"]["url"],
                })

            for s in data.get("stats", []):
                stat_rows.append({
                    "pokemon_id": pid,
                    "base_stat": s["base_stat"],
                    "effort": s["effort"],
                    "stat_name": s["stat"]["name"],
                    "stat_url": s["stat"]["url"],
                })

        df_pokemon = pd.DataFrame(pokemon_rows)
        df_type = pd.DataFrame(type_rows)
        df_ability = pd.DataFrame(ability_rows)
        df_stat = pd.DataFrame(stat_rows)

        return df_pokemon, df_type, df_ability, df_stat
    except Exception as e:
        logging.error(f"Error extracting Pokemon data: {e}")
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame()

def save_staging_to_postgres(df_pokemon, df_type, df_ability, df_stat):
    try:
        engine = postgres_connect()
        df_pokemon.to_sql("stg_pokemon", engine, if_exists="replace", index=False)
        df_type.to_sql("stg_pokemon_type", engine, if_exists="replace", index=False)
        df_ability.to_sql("stg_pokemon_ability", engine, if_exists="replace", index=False)
        df_stat.to_sql("stg_pokemon_stat", engine, if_exists="replace", index=False)
    except Exception as e:
        logging.error(f"Error saving staging data to Postgres: {e}")
    
def run_extract_staging(start_id=1, end_id=151):
    try:
        df_pokemon, df_type, df_ability, df_stat = extract_pokemon_range(start_id, end_id)

        save_staging_to_postgres(df_pokemon, df_type, df_ability, df_stat)
    except Exception as e:
        logging.error(f"Error in run_extract_staging: {e}")
        
with DAG(
    dag_id="poke_to_pg",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["pokemon", "etl", "postgres"]
) as dag:

    extract_and_load = PythonOperator(
        task_id="extract_and_load",
        python_callable=run_extract_staging,
        op_kwargs={"start_id": 1, "end_id": 151}
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt && dbt run --profiles-dir ."
    )

    extract_and_load >> dbt_run