-- Pergunta 4: Quais meses apresentam melhores condições climáticas
-- para atividades externas durante feriados?
-- Condição favorável = classificação 'Agradável' ou 'Quente e ensolarado'
-- (sem chuva forte e sem céu nublado). Considera todas as cidades.

SELECT
    mes,
    ['jan','fev','mar','abr','mai','jun','jul','ago','set','out','nov','dez'][mes] AS nome_mes,
    COUNT(*)                                                           AS dias_feriado,
    COUNT(*) FILTER (WHERE classificacao_climatica IN ('Agradável', 'Quente e ensolarado'))
                                                                       AS dias_favoraveis,
    ROUND(100.0 * COUNT(*) FILTER (WHERE classificacao_climatica IN ('Agradável', 'Quente e ensolarado'))
          / COUNT(*), 1)                                               AS pct_favoravel,
    ROUND(AVG(precipitacao_mm), 1)                                     AS precipitacao_media_mm
FROM fato_clima_calendario
WHERE eh_feriado
GROUP BY mes
ORDER BY pct_favoravel DESC;
