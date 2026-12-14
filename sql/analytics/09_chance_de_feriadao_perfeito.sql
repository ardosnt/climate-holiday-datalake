-- Pergunta 9: Qual a chance de pegar um feriadão perfeito em cada capital?
-- Feriadão = 3+ dias seguidos de folga com pelo menos um feriado.
-- Perfeito = TODOS os dias do feriadão favoráveis ('Agradável' ou 'Quente e ensolarado').

WITH dias AS (
    SELECT
        *,
        data - CAST(ROW_NUMBER() OVER (PARTITION BY cidade ORDER BY data) AS INTEGER) AS bloco
    FROM fato_clima_calendario
    WHERE eh_feriado_prolongado
),

feriadoes AS (
    SELECT
        cidade,
        bloco,
        BOOL_AND(classificacao_climatica IN ('Agradável', 'Quente e ensolarado')) AS perfeito,
        BOOL_OR(classificacao_climatica = 'Chuvoso')                              AS teve_dia_chuvoso
    FROM dias
    GROUP BY cidade, bloco
)

SELECT
    cidade,
    COUNT(*)                                            AS feriadoes,
    COUNT(*) FILTER (WHERE perfeito)                    AS feriadoes_perfeitos,
    ROUND(100.0 * AVG(perfeito::INT), 0)                AS pct_perfeitos,
    COUNT(*) FILTER (WHERE teve_dia_chuvoso)            AS feriadoes_com_dia_chuvoso,
    ROUND(100.0 * AVG(teve_dia_chuvoso::INT), 0)        AS pct_com_dia_chuvoso
FROM feriadoes
GROUP BY cidade
ORDER BY pct_perfeitos DESC, pct_com_dia_chuvoso ASC;
