-- Common Drug Codes for India -> PostgreSQL
CREATE SCHEMA IF NOT EXISTS abdm;
SET search_path TO abdm;

CREATE TABLE substance (
  id bigint PRIMARY KEY,            -- SNOMED CT concept id (SCTID)
  name text NOT NULL, cas_number text, unii text, description text,
  molecular_weight text, toxicity text, smiles text, inchi text,
  iupac_name text, molecular_formula text, last_updated_on date
);
CREATE TABLE route_of_administration (id bigint PRIMARY KEY, name text NOT NULL);
CREATE TABLE dose_form (id bigint PRIMARY KEY, name text NOT NULL);
CREATE TABLE supplier (id bigint PRIMARY KEY, name text NOT NULL, country text);
CREATE TABLE product (id bigint PRIMARY KEY, name text NOT NULL);
CREATE TABLE generic (
  id bigint PRIMARY KEY, name text NOT NULL,
  dose_form_id bigint,              -- no FK: not every form id exists in dose_form
  therapeutic_role text, indication text, contraindication text,
  drug_interaction text, classification text, source text, last_updated_on date
);
-- '+'-separated lists become junction tables
CREATE TABLE generic_substance (generic_id bigint REFERENCES generic(id),
  substance_id bigint, PRIMARY KEY (generic_id, substance_id));
CREATE TABLE generic_route (generic_id bigint REFERENCES generic(id),
  route_id bigint, PRIMARY KEY (generic_id, route_id));
CREATE TABLE brand (
  id bigint PRIMARY KEY, name text NOT NULL,
  product_id bigint, supplier_id bigint, generic_id bigint,
  license_number text, license_status text, excipient text, last_updated_on date
);
CREATE INDEX ON brand(generic_id);
CREATE INDEX ON generic_substance(substance_id);

-- Your link to SNOMED (BioPortal SCTSPA / any edition): join on the SCTID
CREATE TABLE snomed_concept (
  sctid bigint PRIMARY KEY, preferred_term text, edition text, source_url text
);
CREATE TABLE snomed_relationship (
  source_sctid bigint, type_sctid bigint, type_name text, destination_sctid bigint,
  PRIMARY KEY (source_sctid, type_sctid, destination_sctid)
);
