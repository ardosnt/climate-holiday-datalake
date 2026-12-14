-- Pergunta 6: Quais feriados prolongados apresentaram condições meteorológicas desfavoráveis?
-- Feriado prolongado = 3+ dias seguidos de folga (sábado, domingo ou feriado) com pelo menos um feriado.
-- Desfavorável = metade ou mais dos dias do feriadão classificados como 'Chuvoso' ou 'Nublado'.

WITH dias AS (
    SELECT
        *,
        -- identifica cada feriadão (dias seguidos) dentro de cada cidade
        data - CAST(ROW_NUMBER() OVER (PARTITION BY cidade ORDER BY data) AS INTEGER) AS bloco
    FROM fato_clima_calendario
    WHERE eh_feriado_prolongado
),

feriadoes AS (
    SELECT
        cidade,
        ANY_VALUE(nome_feriado_prolongado)                                        AS feriado,
        MIN(data)                                                                 AS inicio,
        MAX(data)                                                                 AS fim,
        COUNT(*)                                                                  AS dias,
        COUNT(*) FILTER (WHERE classificacao_climatica IN ('Chuvoso', 'Nublado')) AS dias_desfavoraveis,
        ROUND(SUM(precipitacao_mm), 1)                                            AS chuva_total_mm
    FROM dias
    GROUP BY cidade, bloco
)

SELECT *
FROM feriadoes
WHERE dias_desfavoraveis * 2 >= dias
ORDER BY chuva_total_mm DESC;
