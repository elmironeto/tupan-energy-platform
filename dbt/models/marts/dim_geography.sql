-- Dimensão geográfica canônica (27 UFs do Brasil + EX internacional + NA fallback).
WITH uf_catalog(state_uf, state_name, brazil_region, default_subsystem_id) AS (
    VALUES
        ('AC', 'Acre', 'Norte', 'N'),
        ('AL', 'Alagoas', 'Nordeste', 'NE'),
        ('AM', 'Amazonas', 'Norte', 'N'),
        ('AP', 'Amapá', 'Norte', 'N'),
        ('BA', 'Bahia', 'Nordeste', 'NE'),
        ('CE', 'Ceará', 'Nordeste', 'NE'),
        ('DF', 'Distrito Federal', 'Centro-Oeste', 'SE'),
        ('ES', 'Espírito Santo', 'Sudeste', 'SE'),
        ('GO', 'Goiás', 'Centro-Oeste', 'SE'),
        ('MA', 'Maranhão', 'Nordeste', 'NE'),
        ('MG', 'Minas Gerais', 'Sudeste', 'SE'),
        ('MS', 'Mato Grosso do Sul', 'Centro-Oeste', 'SE'),
        ('MT', 'Mato Grosso', 'Centro-Oeste', 'SE'),
        ('PA', 'Pará', 'Norte', 'N'),
        ('PB', 'Paraíba', 'Nordeste', 'NE'),
        ('PE', 'Pernambuco', 'Nordeste', 'NE'),
        ('PI', 'Piauí', 'Nordeste', 'NE'),
        ('PR', 'Paraná', 'Sul', 'S'),
        ('RJ', 'Rio de Janeiro', 'Sudeste', 'SE'),
        ('RN', 'Rio Grande do Norte', 'Nordeste', 'NE'),
        ('RO', 'Rondônia', 'Norte', 'N'),
        ('RR', 'Roraima', 'Norte', 'N'),
        ('RS', 'Rio Grande do Sul', 'Sul', 'S'),
        ('SC', 'Santa Catarina', 'Sul', 'S'),
        ('SE', 'Sergipe', 'Nordeste', 'NE'),
        ('SP', 'São Paulo', 'Sudeste', 'SE'),
        ('TO', 'Tocantins', 'Norte', 'N'),
        ('EX', 'Exterior / Interligação Internacional', 'Internacional', 'NA'),
        ('NA', 'Não Informado', 'Não Informado', 'NA')
)
SELECT
    MD5(state_uf) AS geography_sk,
    state_uf,
    state_name,
    brazil_region,
    default_subsystem_id
FROM uf_catalog
