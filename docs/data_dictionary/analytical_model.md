# Dicionário de Dados e Contratos Analíticos — Camada Gold (Fase 3)

## 1. Dimensões

| Tabela | Chave Primária (PK) | Chaves Estrangeiras (FK) | Granularidade | Estratégia de Atualização |
|---|---|---|---|---|
| `dim_time` | `time_sk` (`BIGINT` `YYYYMMDDHH` UTC) | — | 1 linha por hora UTC observada | Full rebuild via dbt (`table`) |
| `dim_geography` | `geography_sk` (`MD5(state_uf)`) | — | 1 linha por UF brasileira + `EX` + `NA` | Estática canônica via dbt (`table`) |
| `dim_energy_source` | `energy_source_sk` (`MD5(energy_source_code)`) | — | 1 linha por classe energética | Estática canônica via dbt (`table`) |
| `dim_power_plant` | `power_plant_sk` | `geography_sk`, `energy_source_sk` | 1 linha por usina conformada × `is_synthetic` | Full conform ANEEL + ONS via dbt |
| `dim_weather_station` | `weather_station_sk` | `geography_sk` | 1 linha por estação WMO INMET × `is_synthetic` | Full deduplicated via dbt |

## 2. Fatos

| Tabela | PK | FKs | Granularidade | Unidades de Medida |
|---|---|---|---|---|
| `fact_energy_generation` | `energy_generation_sk` | `time_sk`, `power_plant_sk`, `geography_sk`, `energy_source_sk` | Usina × Hora UTC × `is_synthetic` | `generation_mw` (MW) |
| `fact_weather_observation` | `weather_observation_sk` | `time_sk`, `weather_station_sk`, `geography_sk` | Estação WMO × Hora UTC × `is_synthetic` | Precipitação (`mm`), Pressão (`hPa`/`mB`), Radiação (`kJ/m²`), Temperatura (`°C`), Umidade (`%`), Vento (`m/s`) |
| `fact_hydrological_data` | `hydrological_data_sk` | `time_sk`, `geography_sk` | Estação ANA × Timestamp UTC (contrato 0 linhas até ativação ANA) | Vazão (`m³/s`), Cota (`cm`), Chuva (`mm`) |
| `fact_energy_indicators` | `energy_indicator_sk` | `geography_sk`, `energy_source_sk` | Subsistema × UF × Fonte × Data UTC × `is_synthetic` | Energia (`MWh`), Potência (`MW`), Fator de capacidade (`0..1`) |
| `fact_energy_weather_correlation` | `correlation_sk` | `power_plant_sk`, `weather_station_sk`, `energy_source_sk` | Usina × Estação representativa × Fonte × Mês UTC × `is_synthetic` | Correlação Pearson (`-1..+1`), Distância (`km`), Amostra (`horas`) |

## 3. Regras de Negócio e Governança
1. **Padronização Temporal:** Todos os fatos operam em **UTC** (`hour_ts_utc`). Referências originais (`America/Sao_Paulo` no ONS; `UTC` no INMET) são preservadas na Silver. `dim_time` expõe `hour_ts_brt` e o indicador `is_brazil_peak_hour` (18h–20h BRT em dias úteis).
2. **Representatividade Espacial (`int_power_plant_weather_station_map`):** Distância calculada pela fórmula de Haversine (WGS-84, `km`) com classificação explícita: `high` (até 25 km), `medium` (até 50 km), `low` (até 100 km) e `unrepresentative` (acima de 100 km). Somente associações com `within_max_distance_flag = TRUE` entram em `fact_energy_weather_correlation`.
3. **Correlação ≠ Causalidade:** `fact_energy_weather_correlation` fixa `is_causal_inference = FALSE` e `statistical_interpretation_note = 'CORRELATION_ONLY_NOT_CAUSALITY'`.
4. **Isolamento Sintético:** Nenhuma transformação combina dados `real` e `synthetic`; todas as tabelas carregam a coluna `is_synthetic`.
