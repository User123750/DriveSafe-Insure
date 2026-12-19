CREATE TABLE conducteurs (
    driver_id VARCHAR(20) PRIMARY KEY,
    nom VARCHAR(100) NOT NULL,
    age INT NOT NULL,
    annees_permis INT NOT NULL,
    ville VARCHAR(50) NOT NULL
);

CREATE TABLE vehicules (
    vehicle_id VARCHAR(20) PRIMARY KEY,
    driver_id VARCHAR(20) REFERENCES conducteurs(driver_id),
    immatriculation VARCHAR(30) NOT NULL,
    marque VARCHAR(50) NOT NULL,
    puissance_fiscale INT NOT NULL,
    annee INT NOT NULL
);

CREATE TABLE contrats (
    contract_id VARCHAR(20) PRIMARY KEY,
    driver_id VARCHAR(20) REFERENCES conducteurs(driver_id),
    prime_annuelle NUMERIC(10, 2) NOT NULL,
    date_debut DATE NOT NULL,
    statut VARCHAR(20) NOT NULL
);

CREATE TABLE sinistres (
    claim_id VARCHAR(20) PRIMARY KEY,
    contract_id VARCHAR(20) REFERENCES contrats(contract_id),
    date_sinistre TIMESTAMP NOT NULL DEFAULT NOW(),
    montant NUMERIC(10, 2) NOT NULL,
    gravite VARCHAR(20) NOT NULL
);

INSERT INTO conducteurs VALUES
('DRV_001', 'Karim Benali', 34, 12, 'Casablanca'),
('DRV_002', 'Sami El Idrissi', 23, 2, 'Casablanca'),
('DRV_003', 'Salma Tazi', 29, 7, 'Rabat');

INSERT INTO vehicules VALUES
('VEH_001', 'DRV_001', '12345-A-6', 'Dacia Logan', 6, 2021),
('VEH_002', 'DRV_002', '98765-B-6', 'Volkswagen Golf', 8, 2022),
('VEH_003', 'DRV_003', '45678-D-1', 'Peugeot 208', 6, 2023);

INSERT INTO contrats VALUES
('CTR_001', 'DRV_001', 3200.00, '2025-01-10', 'ACTIF'),
('CTR_002', 'DRV_002', 4800.00, '2025-06-01', 'ACTIF'),
('CTR_003', 'DRV_003', 3600.00, '2025-03-15', 'ACTIF');

INSERT INTO sinistres (claim_id, contract_id, montant, gravite) VALUES
('CLM_001', 'CTR_002', 12500.00, 'MOYENNE');
