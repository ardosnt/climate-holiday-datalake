-- Pergunta 2: Quais feriados apresentaram condições quentes e ensolaradas?
-- Quente e ensolarado = temperatura máxima >= P90 da cidade E radiação solar >= P75 da cidade.
-- Mostra, para cada feriado, em quantas ocorrências (cidade x ano) ele foi quente e ensolarado.

SELECT
    nome_feriado,
    COUNT(*)                                                      AS ocorrencias_quente_ensolarado,
    COUNT(DISTINCT cidade)                                        AS cidades,
    string_agg(DISTINCT cidade, ', ' ORDER BY cidade)             AS onde,
    string_agg(DISTINCT CAST(ano AS VARCHAR), ', ' ORDER BY CAST(ano AS VARCHAR)) AS anos,
    ROUND(AVG(temperatura_max), 1)                                AS temperatura_max_media
FROM fato_clima_calendario
WHERE eh_feriado
  AND classificacao_climatica = 'Quente e ensolarado'
GROUP BY nome_feriado
ORDER BY ocorrencias_quente_ensolarado DESC, nome_feriado;
