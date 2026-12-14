# Dicionário de dados — camada Gold

Este documento descreve as tabelas da camada **Gold** do data lake
`climate-holiday-datalake`: o que cada tabela representa, onde ela fica e o
significado, tipo e unidade de cada coluna.

- **Armazenamento:** RustFS (compatível com S3), bucket `gold`, formato **Parquet**
- **Processamento:** DuckDB (`src/transformations/gold.py`)
- **Origem:** camada Silver (`silver/feriados`, `silver/clima`), que vem da
  BrasilAPI (feriados nacionais) e da Open-Meteo (clima diário histórico)
- **Período:** 01/01/2020 a 31/12/2025
- **Cidades:** as 9 capitais do Nordeste (Aracaju, Fortaleza, João Pessoa,
  Maceió, Natal, Recife, Salvador, São Luís, Teresina)
- **Atualização:** a Gold é **recalculada por inteiro** a partir da Silver a cada
  execução e os arquivos são sobrescritos (reexecutar não duplica dados)

## Visão geral

| Tabela | Tipo | Grão (1 linha =) | Linhas (aprox.) | Local |
|---|---|---|---|---|
| `fato_clima_calendario` | Fato (desnormalizada) | 1 cidade em 1 dia | 19.728 | `s3://gold/fato_clima_calendario/` |
| `dim_calendario` | Dimensão | 1 data | 2.192 | `s3://gold/dim_calendario/` |
| `dim_cidade` | Dimensão | 1 cidade | 9 | `s3://gold/dim_cidade/` |
| `resumo_cidade_tipo_dia` | Indicador agregado | 1 cidade × 1 tipo de dia | 27 | `s3://gold/indicadores/` |
| `limiares_cidade` | Indicador / parâmetro | 1 cidade | 9 | `s3://gold/indicadores/` |

**Modelagem:** star schema. A fato já traz os atributos de cidade e calendário
(desnormalizada, para facilitar as consultas); as dimensões também são publicadas
para quem quiser o modelo estrela clássico.
Chaves de ligação: `fato.data = dim_calendario.data` e
`fato.cidade = dim_cidade.cidade`.

---

## 1. `fato_clima_calendario`

Clima diário de cada cidade cruzado com o calendário de feriados, com a
classificação climática do dia. Inclui **todos** os dias (feriados e não
feriados), para permitir comparar feriados com dias comuns.

**Chave única:** (`cidade`, `data`)

### Identificação e calendário

| Coluna | Tipo | Unidade | Descrição |
|---|---|---|---|
| `data` | DATE | — | Data do registro |
| `cidade` | VARCHAR | — | Nome da cidade (ex.: `Maceió`) |
| `estado` | VARCHAR | — | Sigla da UF (ex.: `AL`) |
| `ano` | INTEGER | — | Ano da data |
| `mes` | INTEGER | — | Mês da data (1 a 12) |
| `dia_semana` | VARCHAR | — | Dia da semana por extenso (`segunda-feira` … `domingo`) |
| `tipo_dia` | VARCHAR | — | `Feriado`, `Fim de semana` ou `Dia útil`. Se o feriado cair no fim de semana, vale `Feriado` |
| `eh_fim_semana` | BOOLEAN | — | Verdadeiro se for sábado ou domingo |
| `eh_feriado` | BOOLEAN | — | Verdadeiro se a data for feriado nacional (BrasilAPI) |
| `nome_feriado` | VARCHAR | — | Nome do feriado; nulo se não for feriado. Se houver duas comemorações no mesmo dia, os nomes vêm juntos, separados por ` / ` |
| `eh_feriado_prolongado` | BOOLEAN | — | Verdadeiro se o dia faz parte de um feriado prolongado (ver regra abaixo) |
| `nome_feriado_prolongado` | VARCHAR | — | Feriado(s) que formam o feriadão, em ordem alfabética; nulo fora de feriadão |
| `duracao_prolongado_dias` | BIGINT | dias | Quantos dias seguidos de folga tem o feriadão; nulo fora de feriadão |

### Medições meteorológicas

| Coluna | Tipo | Unidade | Descrição |
|---|---|---|---|
| `temperatura_max` | DOUBLE | °C | Temperatura máxima do dia a 2 m do solo |
| `temperatura_min` | DOUBLE | °C | Temperatura mínima do dia a 2 m do solo |
| `temperatura_media` | DOUBLE | °C | Média simples entre máxima e mínima |
| `precipitacao_mm` | DOUBLE | mm | Precipitação acumulada no dia |
| `insolacao_horas` | DOUBLE | horas | Duração da insolação no dia (a API entrega em segundos; convertido na Silver). **Não usada na classificação** — ver limitações |
| `radiacao_solar` | DOUBLE | MJ/m² | Radiação solar de onda curta acumulada no dia |
| `codigo_clima_wmo` | INTEGER | — | Código de condição do tempo no padrão WMO, como vem da Open-Meteo |

### Classificação (regras do grupo)

| Coluna | Tipo | Unidade | Descrição |
|---|---|---|---|
| `eh_dia_quente` | BOOLEAN | — | `temperatura_max` ≥ percentil 90 da própria cidade |
| `eh_ensolarado` | BOOLEAN | — | `radiacao_solar` ≥ percentil 75 da própria cidade |
| `eh_nublado` | BOOLEAN | — | `radiacao_solar` ≤ percentil 25 da própria cidade |
| `classe_precipitacao` | VARCHAR | — | `Seco` (< 1 mm), `Fraca` (1 a < 10), `Forte` (≥ 10), `Muito forte` (≥ 20), `Extrema` (≥ 50) |
| `classificacao_climatica` | VARCHAR | — | Classificação final do dia: `Chuvoso`, `Quente e ensolarado`, `Nublado` ou `Agradável` (regra e prioridade abaixo) |
| `cenario_potencial` | VARCHAR | — | Possível impacto do tempo (turismo, comércio, delivery, mobilidade). É uma **hipótese**, não previsão de demanda |
| `processado_em` | TIMESTAMP WITH TIME ZONE | — | Data e hora em que a linha foi gerada (rastreabilidade) |

---

## 2. `dim_calendario`

Uma linha por data do período, com os atributos de calendário. Os feriados são
nacionais, então o calendário é o mesmo para todas as cidades.

**Chave única:** `data`

| Coluna | Tipo | Descrição |
|---|---|---|
| `data` | DATE | Data |
| `ano` | INTEGER | Ano |
| `mes` | INTEGER | Mês (1 a 12) |
| `dia_semana` | VARCHAR | Dia da semana por extenso |
| `tipo_dia` | VARCHAR | `Feriado`, `Fim de semana` ou `Dia útil` |
| `eh_fim_semana` | BOOLEAN | Sábado ou domingo |
| `eh_feriado` | BOOLEAN | Feriado nacional |
| `nome_feriado` | VARCHAR | Nome do feriado (nulo se não for) |
| `eh_feriado_prolongado` | BOOLEAN | Faz parte de um feriadão |
| `nome_feriado_prolongado` | VARCHAR | Feriado(s) do feriadão |
| `duracao_prolongado_dias` | BIGINT | Dias seguidos de folga do feriadão |

## 3. `dim_cidade`

Uma linha por cidade analisada (vem de `src/config.py`; só entram cidades que têm
dados na fato).

**Chave única:** `cidade`

| Coluna | Tipo | Unidade | Descrição |
|---|---|---|---|
| `cidade` | VARCHAR | — | Nome da cidade |
| `estado` | VARCHAR | — | Sigla da UF |
| `latitude` | DOUBLE | graus | Latitude usada na consulta à Open-Meteo |
| `longitude` | DOUBLE | graus | Longitude usada na consulta à Open-Meteo |

## 4. `resumo_cidade_tipo_dia`

Indicadores prontos por cidade e tipo de dia, calculados sobre a fato
(período inteiro).

**Chave única:** (`cidade`, `tipo_dia`)

| Coluna | Tipo | Unidade | Descrição |
|---|---|---|---|
| `cidade` | VARCHAR | — | Nome da cidade |
| `estado` | VARCHAR | — | Sigla da UF |
| `tipo_dia` | VARCHAR | — | `Feriado`, `Fim de semana` ou `Dia útil` |
| `qtd_dias` | BIGINT | dias | Quantidade de dias no grupo |
| `temperatura_max_media` | DOUBLE | °C | Média da temperatura máxima |
| `precipitacao_media_mm` | DOUBLE | mm/dia | Precipitação média por dia |
| `pct_dias_com_chuva` | DOUBLE | % | Dias com precipitação ≥ 1 mm |
| `pct_dias_chuva_forte` | DOUBLE | % | Dias com precipitação ≥ 10 mm |
| `insolacao_media_horas` | DOUBLE | horas | Insolação média |
| `radiacao_media_mj_m2` | DOUBLE | MJ/m² | Radiação solar média |
| `pct_quente_ensolarado` | DOUBLE | % | Dias classificados como `Quente e ensolarado` |

## 5. `limiares_cidade`

Percentis calculados para cada cidade e usados nas regras de classificação.
Guardados para documentar e permitir auditar a classificação.

**Chave única:** `cidade`

| Coluna | Tipo | Unidade | Descrição |
|---|---|---|---|
| `cidade` | VARCHAR | — | Nome da cidade |
| `p90_temperatura_max` | DOUBLE | °C | Percentil 90 da temperatura máxima (limite de "dia quente") |
| `p25_radiacao_mj_m2` | DOUBLE | MJ/m² | Percentil 25 da radiação (limite de "nublado") |
| `p75_radiacao_mj_m2` | DOUBLE | MJ/m² | Percentil 75 da radiação (limite de "ensolarado") |
| `p25_insolacao_horas` | DOUBLE | horas | Percentil 25 da insolação (só registro; não usado) |
| `p75_insolacao_horas` | DOUBLE | horas | Percentil 75 da insolação (só registro; não usado) |
| `periodo_inicio` | DATE | — | Primeira data usada no cálculo |
| `periodo_fim` | DATE | — | Última data usada no cálculo |

---

## Regras de negócio

### Classificação climática do dia (`classificacao_climatica`)

Aplicada nesta ordem de prioridade (a primeira que for verdadeira vale):

1. **Chuvoso** — `precipitacao_mm` ≥ 10
2. **Quente e ensolarado** — `eh_dia_quente` **e** `eh_ensolarado`
3. **Nublado** — `eh_nublado`
4. **Agradável** — nenhum dos anteriores

**Justificativa dos limites:**
- **Chuva:** limites fixos dos índices de extremos climáticos da OMM/ETCCDI
  (R1mm, R10mm, R20mm) e do aviso de chuva do INMET (a partir de 50 mm/dia).
- **Temperatura e radiação:** percentis da própria cidade, porque "quente" e
  "ensolarado" dependem do lugar (32 °C é comum em Teresina e raro em Salvador).
  É a mesma lógica do índice TX90p do ETCCDI.

### Cenário potencial (`cenario_potencial`)

| Condição | Cenário |
|---|---|
| Chuva `Muito forte` ou `Extrema` | Risco à mobilidade urbana; possível alta no delivery |
| `Chuvoso` (demais) | Possível alta no delivery; lazer ao ar livre prejudicado |
| `Quente e ensolarado` | Favorável ao turismo e lazer ao ar livre |
| `Nublado` | Favorável a comércio e lazer em ambientes fechados |
| `Agradável` | Favorável a atividades externas |

### Feriado prolongado

Sequência de **3 ou mais dias seguidos de folga** (sábado, domingo ou feriado)
que contenha **pelo menos um feriado**. Ex.: Tiradentes numa segunda forma
sábado + domingo + segunda = 3 dias. Feriado numa terça ou quinta **não** conta
como prolongado (a "ponte" não é folga oficial).

---

## Validações de qualidade (executadas a cada carga)

| Validação | Esperado |
|---|---|
| Linhas da Silver (clima) = linhas da fato | diferença 0 (o `LEFT JOIN` não cria nem perde linhas) |
| Duplicados por (`cidade`, `data`) na fato | 0 |
| Feriados da Silver sem correspondência na fato | 0 |
| Cidades da fato ausentes em `dim_cidade` | 0 |
| Dias com classificação `Indeterminado` (falta de dado) | 0 |

## Limitações conhecidas

- **Insolação:** a `insolacao_horas` da Open-Meteo é estimada por modelo e,
  perto do Equador, quase sempre se aproxima da duração do dia (~11–12 h), sem
  separar dia de sol de dia nublado. Por isso a classificação usa a
  **radiação solar**.
- **Dados de reanálise:** a Open-Meteo fornece dados modelados para uma
  coordenada, não medições de estação meteorológica.
- **Só feriados nacionais:** feriados estaduais e municipais (ex.: São João)
  não estão na BrasilAPI e não entram na análise.
- **Amostra de feriados:** são ~80 feriados por cidade contra ~1.500 dias
  úteis; diferenças pequenas entre os dois grupos podem ser acaso.
- **Cenário potencial** é hipótese de impacto, não previsão de demanda.
