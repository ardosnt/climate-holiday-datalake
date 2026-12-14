-- Pergunta 8: Dá para confiar no clima de um feriado? (previsibilidade ano a ano)
-- Para cada feriado em cada cidade, olha ano a ano se o feriado foi favorável
-- (metade ou mais dos dias do feriado 'Agradável' ou 'Quente e ensolarado').
--   Confiável (bom)  = favorável em >= 80% dos anos
--   Confiável (ruim) = favorável em <= 20% dos anos
--   Imprevisível     = no meio: em alguns anos bom, em outros ruim
-- Só entram feriados com 4+ anos de dados (exclui Dia da Consciência Negra).

WITH por_ano AS (
    SELECT
        nome_feriado,
        cidade,
        ano,
        AVG((classificacao_climatica IN ('Agradável', 'Quente e ensolarado'))::INT) >= 0.5 AS ano_favoravel,
        SUM(precipitacao_mm)                                                                AS chuva_no_feriado_mm
    FROM fato_clima_calendario
    WHERE eh_feriado
    GROUP BY nome_feriado, cidade, ano
),

por_feriado_cidade AS (
    SELECT
        nome_feriado,
        cidade,
        COUNT(*)                                        AS anos,
        COUNT(*) FILTER (WHERE ano_favoravel)           AS anos_favoraveis,
        ROUND(100.0 * AVG(ano_favoravel::INT), 0)       AS pct_anos_favoraveis,
        ROUND(MIN(chuva_no_feriado_mm), 1)              AS chuva_ano_mais_seco_mm,
        ROUND(MAX(chuva_no_feriado_mm), 1)              AS chuva_ano_mais_chuvoso_mm
    FROM por_ano
    GROUP BY nome_feriado, cidade
    HAVING COUNT(*) >= 4
)

SELECT
    *,
    CASE
        WHEN pct_anos_favoraveis >= 80 THEN 'Confiável (bom)'
        WHEN pct_anos_favoraveis <= 20 THEN 'Confiável (ruim)'
        ELSE 'Imprevisível'
    END AS previsibilidade
FROM por_feriado_cidade
ORDER BY
    previsibilidade = 'Imprevisível' DESC,
    chuva_ano_mais_chuvoso_mm - chuva_ano_mais_seco_mm DESC;
