import sqlalchemy
from bs4 import BeautifulSoup
import pandas as pd


def clean_html(text: str) -> str:
    if pd.isna(text):
        return text  # mantém NaN
    # Parse do HTML
    soup = BeautifulSoup(str(text), "html.parser")
    # Extrai texto e normaliza espaços/pontuação
    cleaned = soup.get_text(" ", strip=True)
    # cleaned = re.sub(r"\s+", " ", cleaned)                 # espaços múltiplos
    # cleaned = re.sub(r"\s+([,.;:!?])", r"\1", cleaned)     # espaço antes de pontuação
    return cleaned


def salvar_DB(df: pd.DataFrame, dag_id):
    print("salvar_DB")
    df = df.rename(columns={'Termo de pesquisa': 'Termo_de_pesquisa', 'Seção': 'Secao', 'Título':'Titulo'})
    df["Processo"] = ""
    df["Email"] = ""
    df["CNPJ"] = ""
    df["CEP"] = ""
    df["Latitude"] = ""
    df["Longitude"] = ""
    df["Dinheiro"] = ""
    df["id_dag"] = dag_id
    df["Processado"] = -1
    df["Resumo"] = df["Resumo"].apply(clean_html)
    print(df['idmateria'])
    
    db_path = "/opt/airflow/dbdata/anexos.db"
    engine = sqlalchemy.create_engine(f"sqlite:///{db_path}")

    with engine.connect() as conn:
        conn.execute(sqlalchemy.text("""
            CREATE TABLE IF NOT EXISTS atos_dou (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                idmateria VARCHAR(300),
                Consulta VARCHAR(300),
                Grupo VARCHAR(300),
                Termo_de_pesquisa VARCHAR(300),
                Unidade VARCHAR(300),
                Secao VARCHAR(300),
                URL VARCHAR(300),
                Titulo VARCHAR(300),
                Resumo VARCHAR(300),
                Data VARCHAR(300),
                Processo VARCHAR(300),
                Email VARCHAR(300),
                CNPJ VARCHAR(300),
                CEP VARCHAR(300),
                Latitude VARCHAR(300),
                Longitude VARCHAR(300),
                Dinheiro VARCHAR(300),
                id_dag VARCHAR(300),
                Processado INTEGER
            )
        """))

    df.to_sql(
    name="atos_dou",
    con=engine,
    if_exists="append",
    index=False,
    dtype={
        "idmateria": sqlalchemy.types.VARCHAR(length=300),
        "Consulta": sqlalchemy.types.VARCHAR(length=300),
        "Grupo": sqlalchemy.types.VARCHAR(length=300),
        "Termo_de_pesquisa": sqlalchemy.types.VARCHAR(length=300),
        "Unidade": sqlalchemy.types.VARCHAR(length=300),
        "Secao": sqlalchemy.types.VARCHAR(length=300),
        "URL": sqlalchemy.types.VARCHAR(length=300),
        "Titulo": sqlalchemy.types.VARCHAR(length=300),
        "Resumo": sqlalchemy.types.VARCHAR(length=300),
        "Data": sqlalchemy.types.VARCHAR(length=300),
        "Processo": sqlalchemy.types.VARCHAR(length=300),
        "Email": sqlalchemy.types.VARCHAR(length=300),
        "CNPJ": sqlalchemy.types.VARCHAR(length=300),
        "CEP": sqlalchemy.types.VARCHAR(length=300),
        "Latitude": sqlalchemy.types.VARCHAR(length=300),
        "Longitude": sqlalchemy.types.VARCHAR(length=300),
        "Dinheiro": sqlalchemy.types.VARCHAR(length=300),
        "id_dag": sqlalchemy.types.VARCHAR(length=300),
        "Processado": sqlalchemy.types.INTEGER
        },
    )