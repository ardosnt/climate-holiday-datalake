import os
import boto3

from dotenv import load_dotenv
from botocore.config import Config

load_dotenv()


def conectar_rustfs():

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["AWS_ENDPOINT_URL"],
        aws_access_key_id=(
            os.getenv("AWS_ACCESS_KEY")
            or os.getenv("AWS_ACCESS_KEY_ID")
            or os.environ["RUSTFS_ACCESS_KEY"]
        ),
        aws_secret_access_key=(
            os.getenv("AWS_SECRET_ACCESS_KEY")
            or os.environ["RUSTFS_SECRET_KEY"]
        ),
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"}
        )
    )

    return s3

def salvar_objeto(
    bucket: str,
    chave: str,
    conteudo: bytes
):

    s3 = conectar_rustfs()

    resposta = s3.put_object(
        Bucket=bucket,
        Key=chave,
        Body=conteudo,
        ContentType="application/json"
    )

    return resposta





if __name__ == "__main__":

    s3 = conectar_rustfs()

    resposta = s3.list_buckets()

    for bucket in resposta["Buckets"]:
        print(bucket["Name"])