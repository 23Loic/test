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

    # -- GBIF Backbone (Darwin Core Archive, ~700 MB zip avec headers) --
    gbif_backbone_url: str = (
        "https://hosted-datasets.gbif.org/datasets/backbone/current/backbone.zip"
    )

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

    # -- Noms de colonnes dans le backbone DwC-A (Taxon.tsv avec headers) --
    # Ces noms correspondent au Darwin Core standard.
    col_taxon_id: str = "taxonID"
    col_scientific_name: str = "scientificName"
    col_canonical_name: str = "canonicalName"
    col_kingdom: str = "kingdom"
    col_phylum: str = "phylum"
    col_class: str = "class"
    col_taxon_rank: str = "taxonRank"
    col_taxonomic_status: str = "taxonomicStatus"

    # -- Taxons de reference pour validation rapide --
    @property
    def validation_probes(self) -> dict:
        return {
            "212": {"col_class": "Aves"},
            "359": {"col_class": "Mammalia"},
        }

    # -- Filtrage metier --
    animalia_kingdom: str = "Animalia"
    plantae_kingdom: str = "Plantae"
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
