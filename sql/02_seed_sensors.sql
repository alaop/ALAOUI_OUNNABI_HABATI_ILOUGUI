INSERT INTO sensors (sensor_id, name, zone_type, lat, lon) VALUES
    ('CAP_001', 'Anza - zone portuaire',        'industrielle',  30.4410, -9.6560),
    ('CAP_002', 'Agadir centre',                'trafic',        30.4202, -9.5982),
    ('CAP_003', 'Hay Mohammadi',                'residentielle', 30.4050, -9.5560),
    ('CAP_004', 'Inezgane - gare routière',     'trafic',        30.3550, -9.5370),
    ('CAP_005', 'Ait Melloul - centre',         'residentielle', 30.3340, -9.4970),
    ('CAP_006', 'Ait Melloul - zone industrielle', 'industrielle', 30.3200, -9.5100)
ON CONFLICT (sensor_id) DO NOTHING;