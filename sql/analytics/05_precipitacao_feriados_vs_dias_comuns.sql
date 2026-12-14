-- Pergunta 5: Existe diferença na precipitação média entre feriados e dias comuns?
-- Dia comum = dia útil (nem feriado, nem fim de semana).
-- Diferença positiva = choveu mais, em média, nos feriados.
-- Atenção: são ~80 feriados por cidade contra ~1.500 dias úteis;
-- diferenças pequenas podem ser só acaso (amostra pequena de feriados).

SELECT
    COALESCE(cidade, 'TODAS')                                              AS cidade,
    ROUND(AVG(precipitacao_mm) FILTER (WHERE tipo_dia = 'Feriado'), 2)     AS precip_media_feriado_mm,
    ROUND(AVG(precipitacao_mm) FILTER (WHERE tipo_dia = 'Dia útil'), 2)    AS precip_media_dia_util_mm,
    ROUND(AVG(precipitacao_mm) FILTER (WHERE tipo_dia = 'Feriado')
        - AVG(precipitacao_mm) FILTER (WHERE tipo_dia = 'Dia útil'), 2)    AS diferenca_mm,
    ROUND(100.0 * AVG((precipitacao_mm >= 1)::INT) FILTER (WHERE tipo_dia = 'Feriado'), 1)
                                                                           AS pct_dias_chuva_feriado,
    ROUND(100.0 * AVG((precipitacao_mm >= 1)::INT) FILTER (WHERE tipo_dia = 'Dia útil'), 1)
                                                                           AS pct_dias_chuva_dia_util
FROM fato_clima_calendario
GROUP BY ROLLUP (cidade)
ORDER BY GROUPING(cidade), cidade;
