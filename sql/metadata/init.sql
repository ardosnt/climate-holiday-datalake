
CREATE TABLE IF NOT EXISTS controle_cargas (

    id SERIAL PRIMARY KEY,

    nome_arquivo VARCHAR(255),

    caminho_arquivo TEXT,

    fonte_origem VARCHAR(50) NOT NULL,

    url_origem TEXT,

    hash_md5 VARCHAR(32),

    tamanho_bytes BIGINT,

    quantidade_registros INTEGER,

    camada VARCHAR(10) NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'pendente',

    data_ingestao TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    mensagem_erro TEXT,

    CHECK (camada IN ('bronze', 'silver', 'gold')),

    CHECK (status IN ('pendente', 'sucesso', 'erro')),

    CHECK (tamanho_bytes >= 0),

    CHECK (quantidade_registros >= 0)

);
