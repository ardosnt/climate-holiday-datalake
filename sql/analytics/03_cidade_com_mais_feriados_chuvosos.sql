-- Pergunta 3: Qual cidade possui maior proporção de feriados chuvosos?
-- Feriado chuvoso = classificação climática 'Chuvoso' (precipitação >= 10 mm).

SELECT
    cidade,
    estado,
    COUNT(*)                                                           AS feriados,
    COUNT(*) FILTER (WHERE classificacao_climatica = 'Chuvoso')        AS feriados_chuvosos,
    ROUND(100.0 * COUNT(*) FILTER (WHERE classificacao_climatica = 'Chuvoso') / COUNT(*), 1)
                                                                       AS pct_feriados_chuvosos,
    ROUND(AVG(precipitacao_mm), 1)                                     AS precipitacao_media_mm
FROM fato_clima_calendario
WHERE eh_feriado
GROUP BY cidade, estado
ORDER BY pct_feriados_chuvosos DESC;
