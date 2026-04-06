from airflow import DAG
from airflow.decorators import task
from datetime import datetime
import pandas as pd
import requests
from airflow.models import Variable
import json

with DAG(
    dag_id='dag_ticketmaster_el',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    @task()
    def extrair():
        url = "https://app.ticketmaster.com/discovery/v2/events.json"
        
        api_key = Variable.get("ticketmaster_key")

        params = {
            "countryCode": "BR",
            "size": 50
        }

        response = requests.get(url, params={**params, "apikey": api_key})

        if response.status_code == 200:
            data = response.json()
            eventos = data.get('_embedded', {}).get('events', [])
            return eventos
        else:
            raise Exception(f"Erro {response.status_code} - {response.text}")

    @task()
    def salvar_csv(dados):
        df = pd.DataFrame(dados)

        # converte colunas complexas em string
        for col in df.columns:
            df[col] = df[col].apply(lambda x: json.dumps(x) if isinstance(x, (dict, list)) else x)

        caminho = "/home/iara/airflow/events_el.csv"
        windows_path = "/mnt/c/Users/iarak/mlops/lab-1/events_el.csv"

        df.to_csv(caminho, index=False)
        df.to_csv(windows_path, index=False)

        print("CSV bruto salvo")

    dados = extrair()
    salvar_csv(dados)