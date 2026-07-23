
-- INITIALISATION DU DATA WAREHOUSE BANCAIRE

-- Base Airflow
CREATE DATABASE airflow_db;
GRANT ALL PRIVILEGES ON DATABASE airflow_db TO banque_user;

-- TABLE BRONZE : données brutes
CREATE TABLE IF NOT EXISTS bronze_transactions (
    id_raw            SERIAL PRIMARY KEY,
    id_transaction    VARCHAR(20),
    date_operation    VARCHAR(30),
    num_compte        VARCHAR(25),
    nom_client        VARCHAR(100),
    prenom_client     VARCHAR(100),
    type_operation    VARCHAR(30),
    montant           VARCHAR(50),
    devise            VARCHAR(10),
    libelle           TEXT,
    agence            VARCHAR(50),
    statut            VARCHAR(20),
    date_ingestion    TIMESTAMP DEFAULT NOW()
);

-- TABLE SILVER : données nettoyées
CREATE TABLE IF NOT EXISTS silver_transactions (
    id_transaction      VARCHAR(20) PRIMARY KEY,
    date_operation      DATE,
    annee               INT,
    mois                INT,
    trimestre           INT,
    jour_semaine        VARCHAR(20),
    num_compte          VARCHAR(25),
    nom_client          VARCHAR(100),
    prenom_client       VARCHAR(100),
    nom_complet         VARCHAR(200),
    type_operation      VARCHAR(20),
    montant_brut        NUMERIC(15,2),
    devise              VARCHAR(5),
    montant_fcfa        NUMERIC(15,2),
    libelle             TEXT,
    agence              VARCHAR(50),
    statut              VARCHAR(20),
    categorie_montant   VARCHAR(30),
    est_debit           BOOLEAN,
    date_traitement     TIMESTAMP DEFAULT NOW()
);

-- TABLE GOLD : agrégats par agence
CREATE TABLE IF NOT EXISTS gold_transactions_par_agence (
    agence              VARCHAR(50),
    mois                INT,
    annee               INT,
    nb_transactions     INT,
    montant_total       NUMERIC(15,2),
    montant_moyen       NUMERIC(15,2),
    nb_virements        INT,
    nb_depots           INT,
    nb_retraits         INT,
    nb_paiements        INT,
    date_calcul         TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (agence, mois, annee)
);

-- TABLE GOLD : agrégats par compte
CREATE TABLE IF NOT EXISTS gold_transactions_par_compte (
    num_compte          VARCHAR(25) PRIMARY KEY,
    nom_complet         VARCHAR(200),
    nb_transactions     INT,
    montant_total       NUMERIC(15,2),
    derniere_operation  DATE,
    agence              VARCHAR(50),
    date_calcul         TIMESTAMP DEFAULT NOW()
);

-- TABLE DE SUIVI DU PIPELINE
CREATE TABLE IF NOT EXISTS pipeline_logs (
    id              SERIAL PRIMARY KEY,
    etape           VARCHAR(50),
    statut          VARCHAR(20),
    nb_lignes_in    INT,
    nb_lignes_out   INT,
    nb_erreurs      INT,
    message         TEXT,
    debut           TIMESTAMP,
    fin             TIMESTAMP DEFAULT NOW()
);
