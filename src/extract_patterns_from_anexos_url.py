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
from airflow.operators.python import PythonOperator
from airflow import Dataset
import sqlite3
import pandas as pd
import requests

# from hooks.dou_hook import DOUHook
import logging
import time
from bs4 import BeautifulSoup
import re
import json


import pandas as pd
from openpyxl import load_workbook
from openpyxl.worksheet.table import Table, TableStyleInfo
from openpyxl.utils import get_column_letter
from openpyxl.styles import Alignment

path = "/opt/airflow/dbdata/anexos.db"
nome_tabela = "atos_dou"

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


def buscar_df_url_em_pdf():
    # Conecta ao banco
    conn = sqlite3.connect(path)

    # Lê itens não processados na tabela
    df = pd.read_sql_query(f"SELECT * FROM {nome_tabela} WHERE Processado = -1", conn)
    conn.close()

    return df

def buscar_df():
    # Conecta ao banco
    conn = sqlite3.connect(path)

    # Lê itens não processados na tabela
    df = pd.read_sql_query(f"SELECT * FROM {nome_tabela} WHERE Processado = 0", conn)
    conn.close()

    return df

def converter_url_pdf(**context):
    df: pd.DataFrame = context["ti"].xcom_pull(task_ids="buscar_df_url_em_pdf")
    conn = sqlite3.connect(path)
    cursor = conn.cursor()
    for idx, row in df.iterrows():
        idmateria = row['idmateria']
        id = row["id"]

        nova_url_requisicao = f"https://www.in.gov.br/consulta/-/buscar/dou?q={idmateria}&s=todos&exactDate=all&sortType=0"
        request = _request_page(url=nova_url_requisicao)
        soup = BeautifulSoup(request.content, "html.parser")

        elemento_scrip = soup.find(id="_br_com_seatecnologia_in_buscadou_BuscaDouPortlet_params")

        data = json.loads(elemento_scrip.get_text())

        urlTitle =  f"https://www.in.gov.br/web/dou/-/{data['jsonArray'][0]['urlTitle']}"
        
        cursor.execute(
            """
            UPDATE atos_dou
            SET 
                URL = ?,
                Processado = 0
            WHERE id = ?
            """,
            (urlTitle, id),
        )

    conn.commit()
    conn.close()


def buscar_url(**context):
    df: pd.DataFrame = context["ti"].xcom_pull(task_ids="buscar_df")
    for idx, row in df.iterrows():
        request = _request_page(url=row["URL"])
        soup = BeautifulSoup(request.content, "html.parser")
        text = soup.get_text()

        regexProcesso = re.findall(
            r"\b\d{5}\.\d{6}/\d{4}-\d{2}\b", text
        )  # numero processo
        if regexProcesso:
            matchesString = " , ".join(regexProcesso)
            df.at[idx, "Processo"] = matchesString

        regexEmail = re.findall(
            r"\b[a-zA-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*\b",
            text,
        )  # email
        if regexEmail:
            matchesString = " , ".join(regexEmail)
            df.at[idx, "Email"] = matchesString

        regexCNPJ = re.findall(
            r"\b([0-9]{2}[\.]?[0-9]{3}[\.]?[0-9]{3}[\/]?[0-9]{4}[-]?[0-9]{2})\b",
            text,
        )  # CNPJ
        if regexCNPJ:
            matchesString = " , ".join(regexCNPJ)
            df.at[idx, "CNPJ"] = matchesString

        regexCEP = re.findall(
            r"\b\d{2}\.\d{3}\-\d{3}\b",
            text,
        )  # CEP
        if regexCEP:
            matchesString = " , ".join(regexCEP)
            df.at[idx, "CEP"] = matchesString

        regexLatitude = re.findall(
            r"\b\d{1,3}°\s*\d{1,2}'\s*\d{1,2}\"\s*[NS]\b", text
        )  # regexLatitude
        if regexLatitude:
            matchesString = " , ".join(regexLatitude)
            df.at[idx, "Latitude"] = matchesString

        regexLongitude = re.findall(
            r"\b\d{1,3}°\s*\d{1,2}'\s*\d{1,2}\"\s*[EW]\b",
            text,
        )  # regexLongitude
        if regexLongitude:
            matchesString = " , ".join(regexLongitude)
            df.at[idx, "Longitude"] = matchesString

        regexDinheiro = re.findall(
            r"\bR\$\s*\d{1,3}(?:\.\d{3})*,\d{2}\b",
            text,
        )  # regexLongitude
        if regexDinheiro:
            matchesString = " ; ".join(regexDinheiro)
            df.at[idx, "Dinheiro"] = matchesString

    conn = sqlite3.connect(path)
    cursor = conn.cursor()

    for idx, row in df.iterrows():
        processo = row["Processo"]
        Email = row["Email"]
        CNPJ = row["CNPJ"]
        CEP = row["CEP"]
        Latitude = row["Latitude"]
        Longitude = row["Longitude"]
        Dinheiro = row["Dinheiro"]
        id = row["id"]

        cursor.execute(
            """
            UPDATE atos_dou
            SET 
                Processo = ?,
                Email = ?,
                CNPJ = ?,
                CEP = ?,
                Latitude = ?,
                Longitude = ?,
                Dinheiro = ?,
                Processado = 1
            WHERE id = ?
            """,
            (processo, Email, CNPJ, CEP, Latitude, Longitude, Dinheiro, id),
        )

    conn.commit()
    conn.close()
    return df


def gerar_excel():
    nome_tabela = "atos_dou"
    conn = sqlite3.connect(path)

    # Lê itens na tabela
    df = pd.read_sql_query(f"SELECT * FROM {nome_tabela}", conn)
    conn.close()

    caminho_arquivo = "/opt/airflow/dbdata/saida_openpyxl.xlsx"
    nome_planilha = "atos_dou"
    nome_tabela = "atos_dou_tabela"

    # Larguras (unidade do Excel = aproximadamente nº de caracteres de fonte padrão)
    LARGURA_MIN = 12  # largura mínima que você pediu
    LARGURA_MAX = 40  # opcional (limita colunas muito grandes)
    MARGEM_EXTRA = 2  # “folga” à direita

    # 1) Grava com pandas usando openpyxl
    with pd.ExcelWriter(caminho_arquivo, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=nome_planilha, index=False)

    # 2) Reabre e cria a Table
    wb = load_workbook(caminho_arquivo)
    ws = wb[nome_planilha]

    max_row = ws.max_row
    max_col = ws.max_column
    ultima_col = get_column_letter(max_col)
    ref = f"A1:{ultima_col}{max_row}"

    table = Table(displayName=nome_tabela, ref=ref)
    table.tableStyleInfo = TableStyleInfo(
        name="TableStyleMedium9",  # aqui é SEM espaços (openpyxl)
        showFirstColumn=False,
        showLastColumn=False,
        showRowStripes=True,
        showColumnStripes=False,
    )

    ws.add_table(table)  # <- apenas 1 argumento (o objeto Table)

    wrap_alignment = Alignment(wrap_text=True, vertical="top")
    for row in ws:
        for cell in row:
            cell.alignment = wrap_alignment

    # Manter altura de linha automática:
    # (em geral, Excel recalcula ao abrir; garantir que não há altura fixa)
    for r in range(1, max_row + 1):
        ws.row_dimensions[r].height = None  # None = auto

    # 4) Ajustar larguras com base no conteúdo, respeitando LARGURA_MIN e LARGURA_MAX
    #    A “largura do Excel” é ~nº de caracteres (fonte padrão). Vamos estimar pelo maior texto
    #    de cada coluna, considerando também as quebras de linha explícitas (\n).
    for c in range(1, max_col + 1):
        col_letter = get_column_letter(c)

        # Comprimento máximo entre cabeçalho e células de dados
        max_len = 0

        # Cabeçalho (linha 1)
        header_val = ws[f"{col_letter}1"].value
        if header_val is not None:
            max_len = max(
                max_len, max(len(line) for line in str(header_val).splitlines())
            )

        # Dados
        for cell in ws[col_letter][1:]:
            if cell.value is not None:
                # Se o valor tiver quebras de linha, considerar o maior trecho
                parts = str(cell.value).splitlines()
                longest_line = max(len(p) for p in parts) if parts else 0
                max_len = max(max_len, longest_line)

        # Margem e limites
        width = max(max_len + MARGEM_EXTRA, LARGURA_MIN)
        if LARGURA_MAX:
            width = min(width, LARGURA_MAX)

        ws.column_dimensions[col_letter].width = width

    wb.save(caminho_arquivo)


with DAG(
    dag_id="_extract_patterns_from_anexos_url",
    start_date=pendulum.datetime(2026, 2, 22, tz="America/Sao_Paulo"),
    schedule=[my_db],
    doc_md=__doc__,
    catchup=False,
):
    start = EmptyOperator(task_id="start")
    buscar_df_url_em_pdf = PythonOperator(task_id="buscar_df_url_em_pdf", python_callable=buscar_df_url_em_pdf)
    converter_url_pdf = PythonOperator(task_id="converter_url_pdf", python_callable=converter_url_pdf)
    buscar_df = PythonOperator(task_id="buscar_df", python_callable=buscar_df)
    buscar_url = PythonOperator(
        task_id="buscar_url",
        python_callable=buscar_url,
        provide_context=True,
    )
    gerar_excel = PythonOperator(
        task_id="gerar_excel",
        python_callable=gerar_excel,
    )

    end = EmptyOperator(task_id="end")

(start >> buscar_df_url_em_pdf >> converter_url_pdf >> buscar_df >> buscar_url >> gerar_excel >> end)
