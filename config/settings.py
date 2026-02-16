"""Configuration centralisee du pipeline Bronze.

Toutes les valeurs sont surchargeable via variables d'environnement ou fichier .env.
"""

from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
    )

    # -- Repertoires --
    data_dir: Path = Path("./data")
    log_dir: Path = Path("./logs")
    log_level: str = "INFO"

    # -- GBIF Backbone --
    gbif_backbone_url: str = (
        "https://hosted-datasets.gbif.org/datasets/backbone/current/simple.txt.gz"
    )
    # Taille minimale attendue du backbone (en bytes) pour detecter un telechargement tronque.
    # ~1.5 GB compresse est la taille typique ; on met un seuil conservateur.
    gbif_backbone_min_size: int = 1_000_000_000

    # -- GBIF API --
    gbif_api_base: str = "https://api.gbif.org/v1"
    gbif_rate_limit: float = 10.0
    gbif_max_concurrent: int = 20
    gbif_timeout: int = 30

    # -- Wikipedia --
    wikipedia_api_url: str = "https://en.wikipedia.org/w/api.php"
    wikipedia_titles_dump_url: str = (
        "https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-all-titles-in-ns0.gz"
    )
    wikipedia_rate_limit: float = 1.0
    wikipedia_max_concurrent: int = 5
    wikipedia_timeout: int = 45
    wikipedia_contact_email: str = "your-email@example.com"

    # -- AVONET (morphologie oiseaux) --
    avonet_url: str = "https://figshare.com/ndownloader/files/34480856"

    # -- Pipeline --
    sample_size: int = 0  # 0 = tout traiter
    batch_size: int = 500

    # -- Mapping colonnes backbone GBIF (indices 0-based, sans header) --
    # Ces indices ont ete determines empiriquement. Le pipeline les valide
    # au demarrage contre des taxons de reference.
    col_taxon_id: int = 0
    col_scientific_name: int = 5
    col_canonical_name: int = 7
    col_kingdom_id: int = 10
    col_phylum_name: int = 17
    col_class_name: int = 18
    col_taxon_rank: int = 22
    col_taxonomic_status: int = 23

    # -- Taxons de reference pour validation du mapping --
    # {taxon_id: {"field": valeur_attendue}}
    @property
    def validation_probes(self) -> dict:
        return {
            "212": {"col_class_name": "Aves"},
            "359": {"col_class_name": "Mammalia"},
            "131": {"col_phylum_name": "Tracheophyta"},
        }

    # -- Filtrage metier --
    animalia_kingdom_id: str = "1"
    plantae_kingdom_id: str = "6"
    animalia_risk_classes: set[str] = {"Aves", "Mammalia", "Reptilia", "Amphibia"}
    plantae_phylum: str = "Tracheophyta"

    @property
    def bronze_dir(self) -> Path:
        return self.data_dir / "bronze"

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def state_db_path(self) -> Path:
        return self.data_dir / "pipeline_state.db"

    def ensure_dirs(self) -> None:
        """Cree les repertoires necessaires s'ils n'existent pas."""
        for d in [self.data_dir, self.bronze_dir, self.raw_dir, self.log_dir]:
            d.mkdir(parents=True, exist_ok=True)


settings = Settings()
