
## Infraestrutura e Ambiente Local

### Pré-requisitos
- Docker e Docker Compose (em Windows, recomenda-se WSL 2 com Ubuntu e integração ativada no Docker Desktop)

### Como subir o ambiente
1. Copie o ficheiro de variáveis de ambiente:

       cp .env.example .env

2. Compile a imagem customizada do Airflow e inicie os serviços em segundo plano:

       docker compose build && docker compose up -d

3. Verifique o estado dos contentores:

       docker compose ps

### Interfaces e Credenciais Padrão
- **Apache Airflow:** http://localhost:8080 (usuário: `airflow` / senha: `airflow`)
- **RustFS (Console S3):** http://localhost:9001 (Access Key: `rustfsadmin` / Secret Key: `rustfsadmin`)
- **PostgreSQL:** localhost:5432 (usuário e base definidos no `.env`)

### Buckets do Data Lake
Crie no console do RustFS os buckets da arquitetura medalhão:
- `bronze`
- `silver`
- `gold`
