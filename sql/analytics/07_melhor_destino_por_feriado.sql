-- Pergunta 7: Para cada feriado, qual capital é o melhor (e o pior) destino?
-- Favorável = dia 'Agradável' ou 'Quente e ensolarado' (sem chuva forte e sem céu nublado).
-- Para cada feriado, compara as 9 cidades pelo % de ocorrências favoráveis (2020–2025).
-- Empate no % é desempatado pela menor chuva média.
-- Atenção: Dia da Consciência Negra só é feriado nacional desde 2024 (amostra pequena).

WITH base AS (
    SELECT
        nome_feriado,
        cidade,
        MIN(strftime(data, '%m-%d'))                                       AS ordem_calendario,
        COUNT(*)                                                           AS ocorrencias,
        ROUND(100.0 * AVG((classificacao_climatica IN ('Agradável', 'Quente e ensolarado'))::INT), 1)
                                                                           AS pct_favoravel,
        ROUND(AVG(precipitacao_mm), 1)                                     AS chuva_media_mm
    FROM fato_clima_calendario
    WHERE eh_feriado
    GROUP BY nome_feriado, cidade
),

ranking AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY nome_feriado ORDER BY pct_favoravel DESC, chuva_media_mm ASC, cidade ASC) AS pos_melhor,
        ROW_NUMBER() OVER (PARTITION BY nome_feriado ORDER BY pct_favoravel ASC, chuva_media_mm DESC, cidade DESC) AS pos_pior
    FROM base
)

SELECT
    nome_feriado,
    MAX(ocorrencias)                                                     AS ocorrencias_por_cidade,
    MAX(CASE WHEN pos_melhor = 1 THEN cidade END)                        AS melhor_destino,
    MAX(CASE WHEN pos_melhor = 1 THEN pct_favoravel END)                 AS pct_favoravel_melhor,
    MAX(CASE WHEN pos_pior = 1 THEN cidade END)                          AS pior_destino,
    MAX(CASE WHEN pos_pior = 1 THEN pct_favoravel END)                   AS pct_favoravel_pior,
    MAX(CASE WHEN pos_pior = 1 THEN chuva_media_mm END)                  AS chuva_media_pior_mm,
    COUNT(*) FILTER (WHERE pct_favoravel = 100)                          AS cidades_100pct_favoraveis
FROM ranking
GROUP BY nome_feriado
ORDER BY MIN(ordem_calendario);
