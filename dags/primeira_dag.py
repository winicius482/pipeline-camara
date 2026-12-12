from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="primeira_dag",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["estudo"],
)
def primeira_dag():

    @task
    def dizer_oi():
        print("Oi! Esta é a minha primeira task.")
        return "Winic"

    @task
    def cumprimentar(nome):
        print(f"Olá, {nome}! Recebi seu nome da task anterior.")

    nome = dizer_oi()
    cumprimentar(nome)


primeira_dag()