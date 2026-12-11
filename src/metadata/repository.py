import os
import pg8000.dbapi
from dotenv import load_dotenv

load_dotenv()


def conectar_postgres():

    conexao = pg8000.dbapi.connect(
        host=os.environ["METADATA_DB_HOST"],
        port=int(os.environ["METADATA_DB_PORT"]),
        database=os.environ["METADATA_DB_NAME"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        timeout=10
    )

    return conexao

def registrar_carga(
    nome_arquivo,
    caminho_arquivo,
    fonte_origem,
    url_origem,
    hash_md5,
    tamanho_bytes,
    quantidade_registros,
    camada="bronze",
    status="pendente"
):

    conexao = conectar_postgres()
    cursor = conexao.cursor()

    try:

        sql = """
            INSERT INTO controle_cargas (
                nome_arquivo,
                caminho_arquivo,
                fonte_origem,
                url_origem,
                hash_md5,
                tamanho_bytes,
                quantidade_registros,
                camada,
                status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING id;
        """

        cursor.execute(sql, (
            nome_arquivo,
            caminho_arquivo,
            fonte_origem,
            url_origem,
            hash_md5,
            tamanho_bytes,
            quantidade_registros,
            camada,
            status
        ))

        id_carga = cursor.fetchone()[0]

        conexao.commit()

        return id_carga

    except Exception:

        conexao.rollback()
        raise

    finally:

        cursor.close()
        conexao.close()


def atualizar_status(id_carga, status, mensagem_erro=None):

    conexao = conectar_postgres()
    cursor = conexao.cursor()

    try:

        sql = """
            UPDATE controle_cargas
            SET status = %s,
                mensagem_erro = %s
            WHERE id = %s;
        """

        cursor.execute(sql, (
            status,
            mensagem_erro,
            id_carga
        ))

        if cursor.rowcount == 0:
            raise ValueError("Carga não encontrada")

        conexao.commit()

    except Exception:

        conexao.rollback()
        raise

    finally:

        cursor.close()
        conexao.close()


# Teste de conexão
if __name__ == "__main__":

    conexao = conectar_postgres()
    cursor = conexao.cursor()

    try:
        cursor.execute("SELECT * FROM controle_cargas")

        registros = cursor.fetchall()

        print("Conexão realizada com sucesso!")
        print("Registros:", registros)

    finally:
        cursor.close()
        conexao.close()
