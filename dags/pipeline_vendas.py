import pandas as pd
from prefect import flow, task
from prefect_sqlalchemy import SqlAlchemyConnector
from prefect_sqlalchemy.credentials import SyncDriver
from minio import Minio
from io import BytesIO
import contextlib
import warnings
warnings.filterwarnings('ignore')

# Configurações de conexão
MINIO_CLIENT = Minio(
    "localhost:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)
BUCKET_NAME = "raw-data"
FILE_NAME = "vendas.csv"

# Crie uma instância do conector SQLAlchemy
from prefect_sqlalchemy.credentials import ConnectionComponents

postgres_connector = SqlAlchemyConnector(
    connection_info=ConnectionComponents(
        driver="postgresql+psycopg2",
        username="postgres",
        password="postgres",
        host="localhost",
        port=5432,
        database="postgres"
    )
)

@task
def ingest_data_from_minio(bucket: str, file: str):
    """Ingere dados de um arquivo CSV do MinIO."""
    print(f"Iniciando ingestão do arquivo {file} do bucket {bucket}...")
    
    @contextlib.contextmanager
    def get_minio_object():
        response = None
        try:
            response = MINIO_CLIENT.get_object(bucket, file)
            yield response
        finally:
            if response:
                try:
                    response.close()
                    response.release_conn()
                except:
                    pass
    
    try:
        with get_minio_object() as response:
            data = BytesIO(response.read())
            df = pd.read_csv(data)
            print(f"Arquivo lido com sucesso. Total de {len(df)} registros.")
            return df
    except Exception as e:
        print(f"Erro ao ler arquivo do MinIO: {e}")
        raise

@task
def load_raw_data_to_postgres(df: pd.DataFrame):
    """Carrega o DataFrame bruto para o PostgreSQL."""
    print("Carregando dados brutos para a tabela raw_vendas no PostgreSQL...")
    # Converte a coluna data_venda para datetime
    df['data_venda'] = pd.to_datetime(df['data_venda'])
    
    with postgres_connector.get_connection() as connection:
        # Cria a tabela com os tipos corretos
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS raw_vendas (
                id_venda INTEGER,
                id_produto VARCHAR(10),
                data_venda DATE,
                preco_unitario DECIMAL(10,2),
                quantidade INTEGER,
                regiao VARCHAR(50)
            )
        """))
        
        # Limpa a tabela existente
        connection.execute(text("TRUNCATE TABLE raw_vendas"))
        
        # Insere os dados
        for _, row in df.iterrows():
            connection.execute(
                text("""
                    INSERT INTO raw_vendas (id_venda, id_produto, data_venda, preco_unitario, quantidade, regiao)
                    VALUES (:id_venda, :id_produto, :data_venda, :preco_unitario, :quantidade, :regiao)
                """),
                {
                    "id_venda": row['id_venda'],
                    "id_produto": row['id_produto'],
                    "data_venda": row['data_venda'].date(),
                    "preco_unitario": row['preco_unitario'],
                    "quantidade": row['quantidade'],
                    "regiao": row['regiao']
                }
            )
        connection.commit()
    
    print("Dados brutos carregados com sucesso.")

from sqlalchemy import text

@task
def run_sql_transformation():
    """Executa scripts SQL para transformar dados."""
    print("Executando transformações SQL para criar tabelas silver e gold...")
    with postgres_connector.get_connection() as connection:
        # Lê os scripts SQL
        with open("sql/create_silver_table.sql", "r") as f:
            sql_silver = f.read()
        with open("sql/create_gold_table.sql", "r") as f:
            sql_gold = f.read()
        
        # Executa os scripts SQL usando SQLAlchemy Text
        connection.execute(text(sql_silver))
        connection.execute(text(sql_gold))
        connection.commit()

    print("Transformações SQL concluídas com sucesso.")

@flow(name="Pipeline de Vendas Local")
def vendas_etl_flow():
    """Pipeline principal que orquestra a ingestão e transformação de dados de vendas."""
    try:
        raw_df = ingest_data_from_minio(bucket=BUCKET_NAME, file=FILE_NAME)
        load_raw_data_to_postgres(raw_df)
        run_sql_transformation()
    except Exception as e:
        print(f"Erro durante a execução do pipeline: {e}")
        raise
    finally:
        # Limpa quaisquer conexões pendentes
        try:
            postgres_connector.close()
        except:
            pass

if __name__ == "__main__":
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        vendas_etl_flow()