"""
Anonymise les transcriptions d'un CSV ou d'une table Snowflake.

Usage:
    # Mode CSV
    python anonymize_transcripts.py input.csv output.csv --columns col1 col2

    # Mode Snowflake (lit super_table, écrit super_table_anonymised2)
    python anonymize_transcripts.py --snowflake

Rafraîchir les verbatims du dashboard Mécènes (86) : lancer le mode Snowflake
(une dizaine de minutes sur CPU), puis, depuis dbt/,
    dbt run -s super_table_anonymised_flatten --profiles-dir .
Le run dbt nocturne ne reconstruit pas cette table : elle ne bouge qu'à la main.

Attention : seules les colonnes de SNOWFLAKE_COLUMNS sont anonymisées. Les
autres colonnes de texte libre de super_table (review_call*, etc.) sont
recopiées en clair dans la table de sortie.

Dépendances:
    pip install pandas gliner snowflake-connector-python pyyaml
"""

import argparse
import csv
import os
import re
import sys

import pandas as pd
from gliner import GLiNER
from tqdm import tqdm

# connexion par paire de cles, partagee avec les autres scripts d'ecriture
from sf_conn import load_sf_config, sf_connect


SNOWFLAKE_SOURCE_TABLE = "MOTS_DW.FACT.SUPER_TABLE"
SNOWFLAKE_OUTPUT_TABLE = "MOTS_DW.FACT.SUPER_TABLE_ANONYMISED2"
SNOWFLAKE_COLUMNS = [
    "call0_sendings_benefits_details",
    "call1_sendings_benefits_details",
    "call2_sendings_benefits_details",
    "call3_sendings_benefits_details",
]

GLINER_LABELS = ["person", "location", "phone number"]

WHITELIST = {
    "famille", "family", "contingent talk", "lae", "1001 mots", "appel",
    "vidéo", "video", "message", "call",
}

LABEL_MAP = {
    "person":       "[PRENOM_NOM]",
    "location":     "[ADRESSE]",
    "phone number": "[TELEPHONE]",
    "organization": "[ORGANISATION]",
}

MAX_CHARS = 800


# ---------------------------------------------------------------------------
# Anonymisation
# ---------------------------------------------------------------------------

def anonymize_ner(text: str, model: GLiNER) -> str:
    if len(text) > MAX_CHARS:
        sentences = re.split(r"(?<=[.!?\n])\s+", text)
        if len(sentences) == 1:
            return " ".join(
                anonymize_ner(text[i:i + MAX_CHARS], model)
                for i in range(0, len(text), MAX_CHARS)
            )
        return " ".join(anonymize_ner(s, model) for s in sentences)

    entities = model.predict_entities(text, GLINER_LABELS, threshold=0.6)
    for ent in sorted(entities, key=lambda e: e["start"], reverse=True):
        if len(ent["text"].strip()) < 3:
            continue
        if ent["text"].strip().lower() in WHITELIST:
            continue
        if ent["label"] == "phone number":
            if sum(c.isdigit() for c in ent["text"]) < 6:
                continue
        replacement = LABEL_MAP.get(ent["label"], f"[{ent['label'].upper()}]")
        text = text[:ent["start"]] + replacement + text[ent["end"]:]
    return text


def anonymize_text(text: str, model: GLiNER) -> str:
    if not isinstance(text, str) or not text.strip():
        return text
    return anonymize_ner(text.strip('"'), model)


# ---------------------------------------------------------------------------
# Snowflake I/O
# ---------------------------------------------------------------------------

def read_snowflake(config: dict) -> pd.DataFrame:
    conn = sf_connect(config)
    try:
        print(f"Lecture de {SNOWFLAKE_SOURCE_TABLE}...")
        df = pd.read_sql(f"SELECT * FROM {SNOWFLAKE_SOURCE_TABLE}", conn)
        df.columns = [c.lower() for c in df.columns]
        print(f"  {len(df)} lignes chargées.")
        return df
    finally:
        conn.close()


def write_snowflake(df: pd.DataFrame, config: dict) -> None:
    from snowflake.connector.pandas_tools import write_pandas

    parts = SNOWFLAKE_OUTPUT_TABLE.split(".")
    database, schema, table = parts[0], parts[1], parts[2]

    conn = sf_connect(config)
    try:
        print(f"Écriture dans {SNOWFLAKE_OUTPUT_TABLE}...")
        df.columns = [c.upper() for c in df.columns]
        write_pandas(conn, df, table, database=database, schema=schema,
                     auto_create_table=True, overwrite=True)
        print(f"  {len(df)} lignes écrites.")
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Anonymise les transcriptions d'un CSV ou de Snowflake."
    )
    parser.add_argument("input", nargs="?", help="Fichier CSV source")
    parser.add_argument("output", nargs="?", help="Fichier CSV anonymisé")
    parser.add_argument("--columns", nargs="+", help="Colonnes à anonymiser (mode CSV)")
    parser.add_argument("--sep", default=",", help="Séparateur CSV (défaut: ,)")
    parser.add_argument("--snowflake", action="store_true",
                        help=f"Lit {SNOWFLAKE_SOURCE_TABLE} et écrit {SNOWFLAKE_OUTPUT_TABLE}")
    parser.add_argument("--gliner-model", default="urchade/gliner_multi_pii-v1",
                        help="Modèle GLiNER (défaut: urchade/gliner_multi_pii-v1)")
    args = parser.parse_args()

    if not args.snowflake and not args.input:
        parser.error("Spécifiez un fichier CSV ou --snowflake.")
    if not args.snowflake and not args.columns:
        parser.error("--columns est requis en mode CSV.")

    print(f"Chargement du modèle GLiNER '{args.gliner_model}'...")
    gliner = GLiNER.from_pretrained(args.gliner_model)

    if args.snowflake:
        config = load_sf_config()
        df = read_snowflake(config)
        columns = SNOWFLAKE_COLUMNS
    else:
        df = pd.read_csv(args.input, sep=args.sep)
        columns = args.columns

    missing = [c for c in columns if c not in df.columns]
    if missing:
        print(f"Colonnes introuvables : {missing}")
        print(f"Colonnes disponibles : {list(df.columns)}")
        sys.exit(1)

    source_label = SNOWFLAKE_SOURCE_TABLE if args.snowflake else args.input
    for col in columns:
        tqdm.pandas(desc=f"{source_label} | {col}", unit="row")
        df[col] = df[col].progress_apply(lambda t: anonymize_text(t, gliner))

    if args.snowflake:
        write_snowflake(df, config)
    else:
        df.to_csv(args.output, index=False, sep=args.sep, quoting=csv.QUOTE_MINIMAL)
        print(f"Fichier anonymisé écrit dans : {args.output}")


if __name__ == "__main__":
    main()
