"""
Static DAG that waits for the `anexos.db` database to be updated.

Once new entries are detected, it reads the newly added URLs in the dataset and extracts specific
information from each URL using regex patterns:
- Process number
- Email
- CNPJ
- CEP

After extracting these fields, the DAG updates the database with the parsed information.
"""

from airflow import DAG

# from airflow.providers.standard.operators.python import PythonOperator
import pendulum
import pprint

# import datetime

from airflow.operators.empty import EmptyOperator
from airflow.operators.python import  PythonOperator
from airflow import Dataset
import sqlite3
import pandas as pd
import requests

# from hooks.dou_hook import DOUHook
import logging
import time
from bs4 import BeautifulSoup
import re

path = "/opt/airflow/dbdata/anexos.db"
my_db = Dataset(path)


def _request_page(url: str):
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; Ro-DOU/0.7; +https://github.com/gestaogovbr/Ro-dou)",
        "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
        "Cache-Control": "no-cache",
    }

    try:
        # First try with HTTPS
        response = requests.get(url, headers=headers, timeout=10)

        # Extra Validation
        if not response.url.startswith("https://"):
            logging.warning("Response redirected to HTTP! Final URL: %s", response.url)

        response.raise_for_status()
        return response

    except requests.exceptions.SSLError as ssl_err:
        logging.error("SSL Error: %s", ssl_err)
        logging.info("Trying fallback to HTTP…")

        # Fallback for HTTP
        http_url = url.replace("https://", "http://")
        try:
            response = requests.get(http_url, headers=headers, timeout=10)
            response.raise_for_status()
            logging.warning("Using HTTP fallback. Final URL: %s", response.url)
            return response
        except requests.exceptions.RequestException as e:
            logging.error("HTTP Fallback Error: %s", e)
            raise

    except requests.exceptions.RequestException as e:
        logging.error("General Error accessing DOU API: %s", e)
        logging.info("Sleep. Trying again in 30 seconds...")
        time.sleep(30)
        return requests.get(url, headers=headers, timeout=10)


def gerar_urls():
    # Conecta ao banco
    nome_tabela = "atos_dou"
    conn = sqlite3.connect(path)

    # Lê itens não processados na tabela
    df = pd.read_sql_query(f"SELECT * FROM {nome_tabela} WHERE Processado = 0", conn)
    conn.close()

    return df


def buscar_url(**context):
    df: pd.DataFrame = context["ti"].xcom_pull(task_ids="gerar_urls")
    for idx, row in df.iterrows():
        request = _request_page(url=row["URL"])
        soup = BeautifulSoup(request.content, "html.parser")
        text = soup.get_text()

        regexProcesso = re.findall(
            r"\b\d{5}\.\d{6}/\d{4}-\d{2}\b", text
        )  # numero processo
        if regexProcesso:
            matchesString = ",".join(regexProcesso)
            df.at[idx, "Processo"] = matchesString

        regexEmail = re.findall(
            r"\b[a-zA-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*\b",
            text,
        )  # email
        if regexEmail:
            matchesString = ",".join(regexEmail)
            df.at[idx, "Email"] = matchesString

        regexCNPJ = re.findall(
            r"\b([0-9]{2}[\.]?[0-9]{3}[\.]?[0-9]{3}[\/]?[0-9]{4}[-]?[0-9]{2})\b",
            text,
        )  # CNPJ
        if regexCNPJ:
            matchesString = ",".join(regexCNPJ)
            df.at[idx, "CNPJ"] = matchesString

        regexCEP = re.findall(
            r"\b\d{2}\.\d{3}\-\d{3}\b",
            text,
        )  # CEP
        if regexCEP:
            matchesString = ",".join(regexCEP)
            df.at[idx, "CEP"] = matchesString

    conn = sqlite3.connect(path)
    cursor = conn.cursor()

    for idx, row in df.iterrows():
        processo = row["Processo"]
        Email = row["Email"]
        CNPJ = row["CNPJ"]
        CEP = row["CEP"]
        id = row["id"]

        cursor.execute(
            """
            UPDATE atos_dou
            SET 
                Processo = ?,
                Email = ?,
                CNPJ = ?,
                CEP = ?,
                Processado = 1
            WHERE id = ?
            """,
            (processo, Email, CNPJ, CEP, id),
        )

    conn.commit()
    conn.close()
    return df


with DAG(
    dag_id="extract_patterns_from_anexos_url",
    start_date=pendulum.datetime(2026, 2, 22, tz="America/Sao_Paulo"),
    schedule=[my_db],
    doc_md=__doc__,
    catchup=False,
):
    start = EmptyOperator(task_id="start")
    gerar_urls = PythonOperator(task_id="gerar_urls", python_callable=gerar_urls)
    buscar_url = PythonOperator(
        task_id="buscar_url",
        python_callable=buscar_url,
        provide_context=True,
    )

    end = EmptyOperator(task_id="end")

(start >> gerar_urls >> buscar_url >> end)
