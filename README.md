# Pipeline Bronze - Biodiversite Aeroportuaire

Couche d'ingestion (Bronze) d'un systeme multi-bases de donnees sur la biodiversite aeroportuaire.
Recupere et stocke les donnees **brutes** depuis GBIF, Wikipedia et AVONET pour alimenter les couches
Silver/Gold d'un Agent IA.

## Architecture

```
Sources                    Bronze (ce projet)              Silver (futur)
-------------------        -------------------------       ------------------
GBIF Backbone (TSV)   -->  backbone_animalia.parquet   --> Chunking, embeddings
GBIF Species API       -->  enriched_gbif.parquet       --> Extraction entites
Wikipedia API          -->  enriched_wikipedia.parquet   --> RAG vectoriel
AVONET (Excel)         -->  avonet_raw.parquet           --> Score risque aviaire
```

## Perimetre

### Animalia (classes a risque aeroportuaire)
- Aves, Mammalia, Reptilia, Amphibia

### Plantae
- Phylum Tracheophyta uniquement
- Filtrage par existence de page Wikipedia (notoriete)

### Geographie
- Europe uniquement (via GBIF occurrence API, parametre `continent=EUROPE`)

## Ameliorations par rapport au cahier des charges initial

| Aspect | Original | Amelioration |
|--------|----------|-------------|
| Backbone | Chargement complet en memoire | Streaming filtre (RAM /20) |
| Mapping colonnes | Confiance aveugle | Validation contre taxons de reference |
| Wikipedia check | API (1 req/s, des heures) | Dump titres + lookup O(1) |
| State manager | Pas de versioning | run_id par execution |
| Parquet output | 7 fichiers redondants | 2 backbone + flags booleens |
| Sources | GBIF + Wikipedia | + AVONET (morphologie oiseaux) |
| Crash recovery | Basique | Detection taches IN_PROGRESS bloquees |

## Installation

```bash
python -m venv .venv
source .venv/bin/activate  # Linux/macOS
# .venv\Scripts\activate   # Windows

pip install -r requirements.txt
cp .env.example .env
# Editer .env avec votre email de contact (obligatoire pour Wikipedia)
```

## Usage

```bash
# Execution complete
python main.py

# Mode test (limite a 1000 especes)
python main.py --sample 1000

# Reprendre apres interruption
python main.py --resume

# Executer une seule etape
python main.py --step backbone
python main.py --step filtering
python main.py --step enrichment

# Statistiques
python main.py --stats

# Reinitialiser l'etat
python main.py --reset
```

## Sortie

```
data/bronze/
  backbone_animalia.parquet      # Animalia filtres + flags is_europe, has_wikipedia
  backbone_plantae.parquet       # Plantae filtres + flags is_europe, has_wikipedia
  enriched_gbif.parquet          # Metadonnees GBIF brutes (JSON)
  enriched_wikipedia.parquet     # Contenu Wikipedia brut
  avonet_raw.parquet             # Morphologie oiseaux (AVONET)
```

## Principes de conception

**Idempotence** : chaque tache est tracee dans SQLite. Le pipeline peut etre arrete
et repris sans refaire le travail deja accompli ni retenter les echecs definitifs.

**Ecritures atomiques** : tous les fichiers Parquet sont ecrits via un fichier
temporaire puis renommes, garantissant l'integrite en cas de crash.

**Rate limiting** : token bucket par domaine (aiolimiter) + semaphores de concurrence.
GBIF : 10 req/s, 20 connexions. Wikipedia : 1 req/s, 5 connexions.

**Distinction erreurs** : les 4xx (sauf 429) sont marques comme echecs permanents,
les 5xx et 429 comme retentables avec backoff exponentiel.

## Stack technique

- `aiohttp` : client HTTP async
- `aiolimiter` : rate limiting token bucket
- `tenacity` : retries avec backoff exponentiel
- `duckdb` : traitement SQL in-memory
- `pyarrow` : format Parquet avec compression ZSTD
- `pydantic-settings` : configuration validee
- `structlog` : logs structures
- `tqdm` : barres de progression
- `sqlite3` : tracking d'etat
