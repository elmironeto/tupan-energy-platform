WITH taxonomy(energy_source_code, energy_source_name, source_group, is_renewable) AS (
    VALUES
        ('HIDRAULICA', 'Hidráulica', 'Renovável Despachável', TRUE),
        ('EOLICA', 'Eólica', 'Renovável Intermitente', TRUE),
        ('SOLAR', 'Solar Fotovoltaica', 'Renovável Intermitente', TRUE),
        ('BIOMASSA', 'Biomassa', 'Renovável Despachável', TRUE),
        ('TERMICA', 'Termelétrica Convencional', 'Não Renovável', FALSE),
        ('NUCLEAR', 'Nuclear', 'Baixa Emissão Não Renovável', FALSE),
        ('OUTRAS', 'Outras Fontes', 'Indefinido', FALSE)
)
SELECT
    MD5(energy_source_code) AS energy_source_sk,
    energy_source_code,
    energy_source_name,
    source_group,
    is_renewable
FROM taxonomy
