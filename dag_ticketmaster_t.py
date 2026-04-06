from airflow import DAG
from airflow.decorators import task
from datetime import datetime
import pandas as pd
import json

with DAG(
    dag_id='dag_ticketmaster_t',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    @task()
    def ler_csv():
        caminho = "/home/iara/airflow/events_el.csv"
        df = pd.read_csv(caminho)
        return df.to_dict('records')

    @task()
    def transformar(dados):
        caminho = "/home/iara/airflow/events_el.csv"
    
        df = pd.read_csv(caminho)

        # Converter coluna dates (string -> dict)
        df['dates_parsed'] = df['dates'].apply(lambda x: json.loads(x.replace("'", '"')) if pd.notnull(x) else {})

        df['data_inicio'] = df['dates_parsed'].apply(
            lambda x: x.get('start', {}).get('localDate')
        )
        df['nome_upper'] = df['name'].apply(lambda x: x.upper() if pd.notnull(x) else None)
        df_final = df[['id', 'name', 'nome_upper', 'data_inicio']]
        df_final.to_csv("/home/iara/airflow/events_t.csv", index=False)
        df_final.to_csv("/mnt/c/Users/iarak/mlops/lab-1/events_t.csv", index=False)

        print("Transformação concluída!")

    dados = ler_csv()
    transformar(dados)