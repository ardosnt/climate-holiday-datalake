-- Pergunta 1: Quantos feriados coincidiram com precipitação elevada?
-- Precipitação elevada = chuva forte, >= 10 mm no dia (índice R10mm, ETCCDI/OMM).
-- Cada linha conta um feriado em uma cidade (o mesmo feriado em 9 cidades = 9 ocorrências).

SELECT
    COALESCE(cidade, 'TOTAL')                        AS cidade,
    COUNT(*)                                                     AS feriados_analisados,
    COUNT(*) FILTER (WHERE precipitacao_mm >= 10)                AS feriados_chuva_forte,
    COUNT(*) FILTER (WHERE precipitacao_mm >= 50)                AS feriados_chuva_extrema,
    ROUND(100.0 * COUNT(*) FILTER (WHERE precipitacao_mm >= 10) / COUNT(*), 1)
                                                                 AS pct_chuva_forte
FROM fato_clima_calendario
WHERE eh_feriado
GROUP BY ROLLUP (cidade)
ORDER BY GROUPING(cidade), pct_chuva_forte DESC;
