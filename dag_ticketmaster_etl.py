from airflow import DAG
from airflow.decorators import task # Forma moderna de criar tarefas
from datetime import datetime
import pandas as pd
import requests 
from airflow.models import Variable

with DAG(
    dag_id='dag_ticketmaster_etl', 
    start_date=datetime(2024, 1, 1),
    schedule=None,                # eu disparo a coleta
    catchup=False                
) as dag:

    #Tasks
    @task()
    def extrair():
        url = "https://app.ticketmaster.com/discovery/v2/events.json" 
        api_key = Variable.get("ticketmaster_key")

        params = {
            "countryCode": "BR",
            "size": 50
        }

        response = requests.get(url, params ={**params, "apikey": api_key})

        if response.status_code == 200:
            data = response.json()
            events = data.get('_embedded', {}).get('events', [])
            return events
        else:
            raise Exception(f"ERRO: {response.status_code}")

    @task()
    def transformar(dados):
        events_list = []

        for event in dados:
            name = event.get('name')

            date = None

            if event.get('dates'):
                date = event['dates'].get('start', {}).get('localDate')

            local = None
            city = None

            if event.get('_embedded') and event['_embedded'].get('venues'):
                venue = event['_embedded']['venues'][0]
                local = venue.get('name')
                city = venue.get('city',{}).get('name')

            events_list.append({
                "name": name,
                "date" : date,
                "local" : local,
                "city": city
            })
        return events_list

    @task()
    def carregar(dados_limpos): #salvar no csv
        df_final = pd.DataFrame(dados_limpos)
        
        # dentro do Linux para evitar erros de permissão
        caminho_arquivo = "/home/iara/airflow/events_ticketmaster.csv"

        #salvando no windows tbm
        windows_path = "/mnt/c/Users/iarak/mlops/lab-1/events_ticketmaster.csv" 

        df_final.to_csv(caminho_arquivo, index=False)
        df_final.to_csv(windows_path, index=False)
        print(f"Arquivo salvo com sucesso em: {caminho_arquivo}")
        print(f"Arquivo salvo com sucesso em: {windows_path}")


    #Flowa
    dados_brutos = extrair()
    dados_processados = transformar(dados_brutos)
    carregar(dados_processados)