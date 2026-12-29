#!/usr/bin/env python3
"""Automated, zero-AI official offline drug database builder for my-nephro-data.

Streams official openFDA Drug Labeling bulk JSON partitions one by one,
deduplicates by normalized generic drug name while aggregating all brand and
substance names, deterministically extracts verbatim renal impairment
paragraphs without altering a single medical word, optionally enriches with
official EMA human medicines and schema-validated local monographs, runs strict
integrity and clinical safety gates, compresses to gzip level 9, and emits
manifest.json with SHA-256 verification hashes.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone
import gzip
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from typing import Any, Iterator, Sequence
import zipfile

import ijson
import requests


LOGGER = logging.getLogger("build_db")

SCHEMA_VERSION = 1
DB_FILENAME = "my_nephro_drugs.db"
GZ_FILENAME = "my_nephro_drugs.db.gz"
MANIFEST_FILENAME = "manifest.json"

OPENFDA_DOWNLOAD_INDEX_URL = "https://api.fda.gov/download.json"
EMA_MEDICINES_JSON_URL = (
    "https://www.ema.europa.eu/en/documents/report/"
    "medicines-output-medicines_json-report_en.json"
)
DAILYMED_URL_TEMPLATE = (
    "https://dailymed.nlm.nih.gov/dailymed/drugInfo.cfm?setid={set_id}"
)

DEFAULT_REPO = "moustafaelharery2014/my-nephro-data"
USER_AGENT = (
    "MyNephroDataBuilder/1.0 "
    "(+https://github.com/moustafaelharery2014/my-nephro-data)"
)
DEFAULT_INTER_PARTITION_DELAY = 4.0
HTTP_MAX_RETRIES = 6
RATE_LIMIT_MIN_RETRY_AFTER_SECONDS = 20
RATE_LIMIT_BACKOFF_SECONDS: tuple[int, ...] = (20, 40, 65, 90, 120)
TRANSIENT_BACKOFF_SECONDS: tuple[int, ...] = (3, 6, 12, 24, 48)
DEFAULT_MIN_DRUGS = 1500
REQUIRED_REFERENCE_DRUGS: tuple[str, ...] = (
    "meropenem",
    "vancomycin",
    "metformin",
    "furosemide",
    "apixaban",
    "empagliflozin",
)

RENAL_KEYWORDS: tuple[str, ...] = (
    "renal impairment",
    "renal insufficiency",
    "creatinine clearance",
    "crcl",
    "egfr",
    "gfr",
    "hemodialysis",
    "dialysis",
    "end-stage renal",
    "esrd",
    "kidney",
)

RENAL_KEYWORD_PATTERN = re.compile(
    r"(?:"
    r"\brenal\s+impairment\b"
    r"|\brenal\s+insufficiency\b"
    r"|\bcreatinine\s+clearance\b"
    r"|\bcrcl\b"
    r"|\begfr\b"
    r"|\bgfr\b"
    r"|\bhemodialysis\b"
    r"|\bdialysis\b"
    r"|\bend[-\s]stage\s+renal\b"
    r"|\besrd\b"
    r"|\bkidneys?\b"
    r")",
    re.IGNORECASE,
)

RENAL_SECTION_ORDER: tuple[tuple[str, str], ...] = (
    ("use_in_specific_populations", "Use in Specific Populations"),
    ("dosage_and_administration", "Dosage and Administration"),
    ("warnings_and_cautions", "Warnings and Cautions"),
    ("contraindications", "Contraindications"),
    ("clinical_pharmacology", "Clinical Pharmacology"),
)

EXTRA_DRUG_ALLOWED_KEYS: frozenset[str] = frozenset(
    {
        "generic_name",
        "brand_names",
        "substance_names",
        "pharm_class",
        "route",
        "product_type",
        "renal_impairment_text",
        "boxed_warning",
        "indications_and_usage",
        "dosage_and_administration",
        "use_in_specific_populations",
        "contraindications",
        "warnings_and_cautions",
        "drug_interactions",
        "adverse_reactions",
        "pregnancy_and_lactation",
        "clinical_pharmacology",
        "source",
        "effective_date",
        "set_id",
        "source_url",
    }
)

DRUGS_TABLE_SQL = """
CREATE TABLE drugs (
    id INTEGER PRIMARY KEY,
    generic_key TEXT UNIQUE NOT NULL,
    generic_name TEXT NOT NULL,
    brand_names TEXT NOT NULL DEFAULT '',
    substance_names TEXT NOT NULL DEFAULT '',
    pharm_class TEXT NOT NULL DEFAULT '',
    route TEXT NOT NULL DEFAULT '',
    product_type TEXT NOT NULL DEFAULT '',
    renal_impairment_text TEXT NOT NULL DEFAULT '',
    boxed_warning TEXT NOT NULL DEFAULT '',
    indications_and_usage TEXT NOT NULL DEFAULT '',
    dosage_and_administration TEXT NOT NULL DEFAULT '',
    use_in_specific_populations TEXT NOT NULL DEFAULT '',
    contraindications TEXT NOT NULL DEFAULT '',
    warnings_and_cautions TEXT NOT NULL DEFAULT '',
    drug_interactions TEXT NOT NULL DEFAULT '',
    adverse_reactions TEXT NOT NULL DEFAULT '',
    pregnancy_and_lactation TEXT NOT NULL DEFAULT '',
    clinical_pharmacology TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT '',
    effective_date TEXT NOT NULL DEFAULT '',
    set_id TEXT NOT NULL DEFAULT '',
    source_url TEXT NOT NULL DEFAULT ''
);
"""

DRUGS_FTS_SQL = """
CREATE VIRTUAL TABLE drugs_fts USING fts5(
    generic_name,
    brand_names,
    substance_names,
    pharm_class,
    content='drugs',
    content_rowid='id',
    tokenize='unicode61'
);
"""

DB_META_SQL = """
CREATE TABLE db_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

UPSERT_DRUG_SQL = """
INSERT INTO drugs (
    generic_key,
    generic_name,
    brand_names,
    substance_names,
    pharm_class,
    route,
    product_type,
    renal_impairment_text,
    boxed_warning,
    indications_and_usage,
    dosage_and_administration,
    use_in_specific_populations,
    contraindications,
    warnings_and_cautions,
    drug_interactions,
    adverse_reactions,
    pregnancy_and_lactation,
    clinical_pharmacology,
    source,
    effective_date,
    set_id,
    source_url
) VALUES (
    :generic_key,
    :generic_name,
    :brand_names,
    :substance_names,
    :pharm_class,
    :route,
    :product_type,
    :renal_impairment_text,
    :boxed_warning,
    :indications_and_usage,
    :dosage_and_administration,
    :use_in_specific_populations,
    :contraindications,
    :warnings_and_cautions,
    :drug_interactions,
    :adverse_reactions,
    :pregnancy_and_lactation,
    :clinical_pharmacology,
    :source,
    :effective_date,
    :set_id,
    :source_url
)
ON CONFLICT(generic_key) DO UPDATE SET
    generic_name = excluded.generic_name,
    brand_names = excluded.brand_names,
    substance_names = excluded.substance_names,
    pharm_class = excluded.pharm_class,
    route = excluded.route,
    product_type = excluded.product_type,
    renal_impairment_text = excluded.renal_impairment_text,
    boxed_warning = excluded.boxed_warning,
    indications_and_usage = excluded.indications_and_usage,
    dosage_and_administration = excluded.dosage_and_administration,
    use_in_specific_populations = excluded.use_in_specific_populations,
    contraindications = excluded.contraindications,
    warnings_and_cautions = excluded.warnings_and_cautions,
    drug_interactions = excluded.drug_interactions,
    adverse_reactions = excluded.adverse_reactions,
    pregnancy_and_lactation = excluded.pregnancy_and_lactation,
    clinical_pharmacology = excluded.clinical_pharmacology,
    source = excluded.source,
    effective_date = excluded.effective_date,
    set_id = excluded.set_id,
    source_url = excluded.source_url;
"""


class IntegrityGateError(RuntimeError):
    """Raised when the automated database integrity or clinical safety gate fails."""


@dataclass
class AggregationState:
    """Lightweight in-memory index used during streaming deduplication."""

    best_scores: dict[str, tuple[int, int, int]] = field(default_factory=dict)
    brands: dict[str, dict[str, str]] = field(default_factory=dict)
    substances: dict[str, dict[str, str]] = field(default_factory=dict)
    known_substances: set[str] = field(default_factory=set)
    records_scanned: int = 0
    records_accepted: int = 0

    def register_names(
        self,
        generic_key: str,
        brand_list: Sequence[str],
        substance_list: Sequence[str],
    ) -> None:
        brand_map = self.brands.setdefault(generic_key, {})
        for raw_brand in brand_list:
            cleaned = _collapse_spaces(raw_brand)
            if not cleaned:
                continue
            key = cleaned.casefold()
            existing = brand_map.get(key)
            if existing is None or (_is_all_upper(existing) and not _is_all_upper(cleaned)):
                brand_map[key] = cleaned

        substance_map = self.substances.setdefault(generic_key, {})
        for raw_sub in substance_list:
            cleaned = _collapse_spaces(raw_sub)
            if not cleaned:
                continue
            key = cleaned.casefold()
            existing = substance_map.get(key)
            if existing is None or (_is_all_upper(existing) and not _is_all_upper(cleaned)):
                substance_map[key] = cleaned
            norm_sub = normalize_generic_key(cleaned)
            if norm_sub:
                self.known_substances.add(norm_sub)


def _collapse_spaces(text: str) -> str:
    return re.sub(r"\s+", " ", text.strip())


def _is_all_upper(text: str) -> bool:
    letters = [ch for ch in text if ch.isalpha()]
    return bool(letters) and all(ch.isupper() for ch in letters)


def _as_str_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        stripped = value.strip()
        return [stripped] if stripped else []
    if isinstance(value, list):
        result: list[str] = []
        for item in value:
            if isinstance(item, str):
                stripped = item.strip()
                if stripped:
                    result.append(stripped)
        return result
    return []


def _dedupe_strings(values: Sequence[str]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for item in values:
        cleaned = _collapse_spaces(item)
        if not cleaned:
            continue
        key = cleaned.casefold()
        if key not in seen:
            seen.add(key)
            ordered.append(cleaned)
    return ordered


def normalize_generic_key(raw: str | Sequence[str]) -> str:
    """Normalize a generic drug name into a deterministic deduplication key."""
    if isinstance(raw, str):
        text = raw
    else:
        text = ", ".join(_dedupe_strings(list(raw)))

    text = text.strip().lower()
    if not text:
        return ""

    # Standardize unicode dashes and punctuation spacing.
    text = text.replace("\u2013", "-").replace("\u2014", "-").replace("\u2212", "-")
    text = re.sub(r"\s*,\s*", ", ", text)
    text = re.sub(r"\s*;\s*", "; ", text)
    text = re.sub(r"\s*/\s*", " / ", text)
    text = re.sub(r"\s*\+\s*", " + ", text)
    text = re.sub(r"\s*-\s*", "-", text)
    text = re.sub(r"\s+", " ", text)
    text = text.strip(" .,;:/-+")
    return text


def format_display_name(raw: str) -> str:
    """Format a clean human-readable display name while preserving exact words."""
    cleaned = _collapse_spaces(raw)
    if not cleaned:
        return ""
    if _is_all_upper(cleaned) or cleaned.islower():
        return re.sub(
            r"[A-Za-z]+",
            lambda match: match.group(0).capitalize(),
            cleaned,
        )
    return cleaned


def format_effective_date(raw: Any) -> str:
    """Format openFDA YYYYMMDD or ISO dates into YYYY-MM-DD."""
    if not isinstance(raw, str):
        return ""
    text = raw.strip()
    if not text:
        return ""
    if re.fullmatch(r"\d{8}", text):
        return f"{text[0:4]}-{text[4:6]}-{text[6:8]}"
    iso_match = re.match(r"^(\d{4}-\d{2}-\d{2})", text)
    if iso_match:
        return iso_match.group(1)
    dmy_match = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", text)
    if dmy_match:
        return f"{dmy_match.group(3)}-{dmy_match.group(2)}-{dmy_match.group(1)}"
    return ""


def _effective_time_to_int(raw: Any) -> int:
    if not isinstance(raw, str):
        return 0
    digits = re.sub(r"[^0-9]", "", raw)
    if len(digits) >= 8:
        try:
            return int(digits[:8])
        except ValueError:
            return 0
    return 0


def _extract_verbatim_section(value: Any) -> str:
    """Join official section text blocks verbatim without modifying any words."""
    parts = _as_str_list(value)
    if not parts:
        return ""
    deduped: list[str] = []
    seen: set[str] = set()
    for part in parts:
        norm = _collapse_spaces(part).casefold()
        if norm and norm not in seen:
            seen.add(norm)
            deduped.append(part)
    return "\n\n".join(deduped)


def _extract_pregnancy_and_lactation(raw: dict[str, Any]) -> str:
    """Combine verbatim pregnancy/lactation sections from openFDA without alteration."""
    candidate_keys = (
        "pregnancy_and_lactation",
        "pregnancy",
        "lactation",
        "nursing_mothers",
        "pregnancy_or_breast_feeding",
    )
    blocks: list[str] = []
    seen: set[str] = set()
    for key in candidate_keys:
        section_text = _extract_verbatim_section(raw.get(key))
        if not section_text:
            continue
        norm = _collapse_spaces(section_text).casefold()
        if norm not in seen:
            seen.add(norm)
            blocks.append(section_text)
    return "\n\n".join(blocks)


def _split_verbatim_paragraphs(text: str) -> list[str]:
    """Split a verbatim section into paragraphs without altering wording."""
    if not text or not text.strip():
        return []
    if re.search(r"\r?\n\s*\r?\n", text):
        raw_parts = re.split(r"\r?\n\s*\r?\n", text)
    elif "\n" in text or "\r" in text:
        raw_parts = re.split(r"\r?\n", text)
    else:
        raw_parts = [text]
    return [part.strip() for part in raw_parts if part and part.strip()]


def extract_renal_impairment_text(
    sections: dict[str, str],
    extra_renal_section: str = "",
) -> str:
    """Deterministically extract verbatim paragraphs mentioning renal keywords.

    Never alters, summarizes, or paraphrases a single word. Deduplicates
    identical paragraphs across sections while preserving source section headers.
    """
    seen_paragraphs: set[str] = set()
    output_blocks: list[str] = []

    ordered_sources: list[tuple[str, str]] = [
        (header, sections.get(field_name, ""))
        for field_name, header in RENAL_SECTION_ORDER
    ]
    if extra_renal_section and extra_renal_section.strip():
        ordered_sources.insert(0, ("Renal Impairment", extra_renal_section))

    for header, section_text in ordered_sources:
        if not section_text:
            continue
        matched_in_section: list[str] = []
        for paragraph in _split_verbatim_paragraphs(section_text):
            if not RENAL_KEYWORD_PATTERN.search(paragraph):
                continue
            dedup_key = _collapse_spaces(paragraph).casefold()
            if dedup_key in seen_paragraphs:
                continue
            seen_paragraphs.add(dedup_key)
            matched_in_section.append(paragraph)

        if matched_in_section:
            section_body = "\n\n".join(matched_in_section)
            output_blocks.append(f"[{header}]\n{section_body}")

    return "\n\n".join(output_blocks)


def score_monograph(record: dict[str, Any], effective_time_raw: Any) -> tuple[int, int, int]:
    """Score a parsed drug monograph to select the richest, newest verbatim label.

    Prioritizes:
    1. Presence of use_in_specific_populations containing renal keywords
    2. Presence of dosage_and_administration
    3. Presence of drug_interactions
    4. Presence of contraindications and warnings_and_cautions
    5. Newest effective_time (YYYYMMDD)
    6. Total verbatim clinical text length (deterministic tie-breaker)
    """
    points = 0
    specific_pop = record.get("use_in_specific_populations", "")
    if specific_pop and RENAL_KEYWORD_PATTERN.search(specific_pop):
        points += 50
    elif specific_pop:
        points += 5

    if record.get("renal_impairment_text"):
        points += 20
    if record.get("dosage_and_administration"):
        points += 25
    if record.get("drug_interactions"):
        points += 15
    if record.get("contraindications"):
        points += 10
    if record.get("warnings_and_cautions"):
        points += 10
    if record.get("clinical_pharmacology"):
        points += 5
    if record.get("indications_and_usage"):
        points += 5
    if record.get("product_type") == "Prescription":
        points += 5

    effective_int = _effective_time_to_int(effective_time_raw)
    clinical_length = sum(
        len(record.get(col, ""))
        for col in (
            "renal_impairment_text",
            "dosage_and_administration",
            "use_in_specific_populations",
            "drug_interactions",
            "contraindications",
            "warnings_and_cautions",
            "indications_and_usage",
            "clinical_pharmacology",
        )
    )
    return (points, effective_int, clinical_length)


def parse_openfda_record(
    raw: dict[str, Any],
) -> tuple[dict[str, Any], list[str], list[str], tuple[int, int, int]] | None:
    """Filter and parse a single raw openFDA drug labeling record.

    Returns (row_dict, raw_brand_names, raw_substance_names, score) or None if
    the record does not pass clinical filtering.
    """
    if not isinstance(raw, dict):
        return None

    openfda = raw.get("openfda")
    if not isinstance(openfda, dict):
        return None

    product_types = {s.upper() for s in _as_str_list(openfda.get("product_type"))}
    if "HUMAN PRESCRIPTION DRUG" in product_types:
        product_type = "Prescription"
    elif "HUMAN OTC DRUG" in product_types:
        product_type = "OTC"
    else:
        return None

    raw_generics = _dedupe_strings(_as_str_list(openfda.get("generic_name")))
    if not raw_generics:
        return None
    raw_generic_joined = ", ".join(raw_generics)
    generic_key = normalize_generic_key(raw_generic_joined)
    if not generic_key:
        return None

    dosage_and_administration = _extract_verbatim_section(
        raw.get("dosage_and_administration")
    )
    indications_and_usage = _extract_verbatim_section(raw.get("indications_and_usage"))
    if not dosage_and_administration and not indications_and_usage:
        return None

    boxed_warning = _extract_verbatim_section(raw.get("boxed_warning"))
    use_in_specific_populations = _extract_verbatim_section(
        raw.get("use_in_specific_populations")
    )
    contraindications = _extract_verbatim_section(raw.get("contraindications"))
    warnings_and_cautions = _extract_verbatim_section(
        raw.get("warnings_and_cautions")
    ) or _extract_verbatim_section(raw.get("warnings"))
    drug_interactions = _extract_verbatim_section(raw.get("drug_interactions"))
    adverse_reactions = _extract_verbatim_section(raw.get("adverse_reactions"))
    pregnancy_and_lactation = _extract_pregnancy_and_lactation(raw)
    clinical_pharmacology = _extract_verbatim_section(raw.get("clinical_pharmacology"))
    dedicated_renal = _extract_verbatim_section(raw.get("renal_impairment"))

    sections_for_renal = {
        "use_in_specific_populations": use_in_specific_populations,
        "dosage_and_administration": dosage_and_administration,
        "warnings_and_cautions": warnings_and_cautions,
        "contraindications": contraindications,
        "clinical_pharmacology": clinical_pharmacology,
    }
    renal_impairment_text = extract_renal_impairment_text(
        sections_for_renal,
        extra_renal_section=dedicated_renal,
    )

    pharm_classes = _dedupe_strings(
        _as_str_list(openfda.get("pharm_class_epc"))
        + _as_str_list(openfda.get("pharm_class_moa"))
    )
    routes = _dedupe_strings(_as_str_list(openfda.get("route")))
    brand_list = _as_str_list(openfda.get("brand_name"))
    substance_list = _as_str_list(openfda.get("substance_name"))

    set_id = str(raw.get("set_id") or "").strip()
    source_url = DAILYMED_URL_TEMPLATE.format(set_id=set_id) if set_id else ""
    effective_time_raw = raw.get("effective_time")
    effective_date = format_effective_date(effective_time_raw)

    row = {
        "generic_key": generic_key,
        "generic_name": format_display_name(raw_generic_joined),
        "brand_names": "",
        "substance_names": "",
        "pharm_class": " | ".join(pharm_classes),
        "route": " | ".join(routes),
        "product_type": product_type,
        "renal_impairment_text": renal_impairment_text,
        "boxed_warning": boxed_warning,
        "indications_and_usage": indications_and_usage,
        "dosage_and_administration": dosage_and_administration,
        "use_in_specific_populations": use_in_specific_populations,
        "contraindications": contraindications,
        "warnings_and_cautions": warnings_and_cautions,
        "drug_interactions": drug_interactions,
        "adverse_reactions": adverse_reactions,
        "pregnancy_and_lactation": pregnancy_and_lactation,
        "clinical_pharmacology": clinical_pharmacology,
        "source": "openFDA",
        "effective_date": effective_date,
        "set_id": set_id,
        "source_url": source_url,
    }
    score = score_monograph(row, effective_time_raw)
    return row, brand_list, substance_list, score


def stream_openfda_zip(zip_path: Path) -> Iterator[dict[str, Any]]:
    """Stream records from an openFDA JSON zip archive without decompressing to disk."""
    with zipfile.ZipFile(zip_path, "r") as zf:
        json_members = [
            name for name in zf.namelist() if name.lower().endswith(".json")
        ]
        if not json_members:
            raise ValueError(f"No JSON member found inside {zip_path}")
        for member in json_members:
            with zf.open(member, "r") as stream:
                for record in ijson.items(stream, "results.item"):
                    yield record


def init_database(db_path: Path) -> sqlite3.Connection:
    """Create a fresh SQLite database with the official drugs schema."""
    if db_path.exists():
        db_path.unlink()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode = MEMORY;")
    conn.execute("PRAGMA synchronous = OFF;")
    conn.execute("PRAGMA temp_store = MEMORY;")
    conn.execute(DRUGS_TABLE_SQL)
    conn.execute(DB_META_SQL)
    conn.commit()
    return conn


def process_openfda_partition_zip(
    zip_path: Path,
    conn: sqlite3.Connection,
    state: AggregationState,
    commit_batch_size: int = 500,
) -> tuple[int, int]:
    """Stream one openFDA partition zip into SQLite, keeping best monographs."""
    scanned = 0
    accepted = 0
    pending_writes = 0

    for raw_record in stream_openfda_zip(zip_path):
        scanned += 1
        state.records_scanned += 1
        parsed = parse_openfda_record(raw_record)
        if parsed is None:
            continue
        accepted += 1
        state.records_accepted += 1
        row, brand_list, substance_list, score = parsed
        generic_key = row["generic_key"]

        state.register_names(generic_key, brand_list, substance_list)

        prev_score = state.best_scores.get(generic_key)
        if prev_score is None or score > prev_score:
            state.best_scores[generic_key] = score
            conn.execute(UPSERT_DRUG_SQL, row)
            pending_writes += 1
            if pending_writes >= commit_batch_size:
                conn.commit()
                pending_writes = 0

    if pending_writes > 0:
        conn.commit()
    return scanned, accepted


def _parse_numeric_retry_after(headers: Any) -> int | float | None:
    """Parse a numeric Retry-After header value in seconds, or return None."""
    if not headers:
        return None
    raw = headers.get("Retry-After")
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    if value < 0:
        return None
    return int(value) if value.is_integer() else value


def _backoff_for_attempt(schedule: Sequence[int], attempt: int) -> int:
    index = min(max(attempt - 1, 0), len(schedule) - 1)
    return schedule[index]


def _http_get_with_retries(
    session: requests.Session,
    url: str,
    *,
    timeout: int = 60,
    stream: bool = False,
    retries: int = HTTP_MAX_RETRIES,
) -> requests.Response:
    """Perform an HTTP GET with rate-limit (429) and transient (5xx/network) backoff."""
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        response: requests.Response | None = None
        try:
            response = session.get(url, timeout=timeout, stream=stream)
            status_code = response.status_code

            if status_code == 429:
                if attempt < retries:
                    retry_after = _parse_numeric_retry_after(response.headers)
                    if retry_after is not None:
                        sleep_s: int | float = max(
                            retry_after, RATE_LIMIT_MIN_RETRY_AFTER_SECONDS
                        )
                    else:
                        sleep_s = _backoff_for_attempt(
                            RATE_LIMIT_BACKOFF_SECONDS, attempt
                        )
                    response.close()
                    LOGGER.warning(
                        "HTTP 429 Too Many Requests (attempt %d/%d) for %s; "
                        "sleeping %ss before retry",
                        attempt,
                        retries,
                        url,
                        sleep_s,
                    )
                    time.sleep(sleep_s)
                    continue
                response.raise_for_status()

            if 500 <= status_code < 600:
                if attempt < retries:
                    sleep_s = _backoff_for_attempt(TRANSIENT_BACKOFF_SECONDS, attempt)
                    response.close()
                    LOGGER.warning(
                        "HTTP %d server error (attempt %d/%d) for %s; "
                        "retrying in %ss",
                        status_code,
                        attempt,
                        retries,
                        url,
                        sleep_s,
                    )
                    time.sleep(sleep_s)
                    continue
                response.raise_for_status()

            response.raise_for_status()
            return response

        except requests.HTTPError as exc:
            if response is not None:
                response.close()
            exc_resp = getattr(exc, "response", None)
            exc_status = getattr(exc_resp, "status_code", None)
            last_error = exc
            if exc_status == 429 and attempt < retries:
                retry_after = _parse_numeric_retry_after(
                    getattr(exc_resp, "headers", None)
                )
                sleep_s = (
                    max(retry_after, RATE_LIMIT_MIN_RETRY_AFTER_SECONDS)
                    if retry_after is not None
                    else _backoff_for_attempt(RATE_LIMIT_BACKOFF_SECONDS, attempt)
                )
                LOGGER.warning(
                    "HTTP 429 Too Many Requests (attempt %d/%d) for %s; "
                    "sleeping %ss before retry",
                    attempt,
                    retries,
                    url,
                    sleep_s,
                )
                time.sleep(sleep_s)
                continue
            if exc_status is not None and 500 <= exc_status < 600 and attempt < retries:
                sleep_s = _backoff_for_attempt(TRANSIENT_BACKOFF_SECONDS, attempt)
                LOGGER.warning(
                    "HTTP %d server error (attempt %d/%d) for %s; retrying in %ss",
                    exc_status,
                    attempt,
                    retries,
                    url,
                    sleep_s,
                )
                time.sleep(sleep_s)
                continue
            raise

        except (requests.RequestException, OSError) as exc:
            if response is not None:
                response.close()
            last_error = exc
            if attempt < retries:
                sleep_s = _backoff_for_attempt(TRANSIENT_BACKOFF_SECONDS, attempt)
                LOGGER.warning(
                    "HTTP GET failed (attempt %d/%d) for %s: %s; retrying in %ss",
                    attempt,
                    retries,
                    url,
                    exc,
                    sleep_s,
                )
                time.sleep(sleep_s)
                continue
            raise

    assert last_error is not None
    raise last_error


def fetch_openfda_partitions(
    session: requests.Session,
    index_url: str = OPENFDA_DOWNLOAD_INDEX_URL,
) -> tuple[str, list[dict[str, Any]]]:
    """Fetch openFDA download.json and return (last_updated, label_partitions)."""
    LOGGER.info("Fetching openFDA partition index from %s", index_url)
    response = _http_get_with_retries(session, index_url, timeout=60)
    payload = response.json()

    meta = payload.get("meta") or {}
    drug_label = ((payload.get("results") or {}).get("drug") or {}).get("label") or {}
    partitions = drug_label.get("partitions")
    if not isinstance(partitions, list) or not partitions:
        raise ValueError("openFDA download.json contains no drug.label partitions")

    last_updated = str(
        meta.get("last_updated") or drug_label.get("export_date") or ""
    ).strip()
    LOGGER.info(
        "Discovered %d openFDA drug label partitions (last_updated=%s)",
        len(partitions),
        last_updated or "unknown",
    )
    return last_updated, partitions


def download_file_streaming(
    session: requests.Session,
    url: str,
    destination: Path,
    timeout: int = 180,
) -> None:
    """Download a remote file in streaming chunks to keep memory usage low."""
    response = _http_get_with_retries(session, url, timeout=timeout, stream=True)
    try:
        with destination.open("wb") as fh:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    fh.write(chunk)
    finally:
        response.close()


def _get_ci_field(item: dict[str, Any], candidate_keys: Sequence[str]) -> str:
    lowered = {k.strip().lower(): v for k, v in item.items() if isinstance(k, str)}
    for key in candidate_keys:
        val = lowered.get(key.lower())
        if isinstance(val, str) and val.strip():
            return val.strip()
        if isinstance(val, list):
            joined = ", ".join(_dedupe_strings(_as_str_list(val)))
            if joined:
                return joined
    return ""


def merge_ema_records(
    ema_payload: Any,
    conn: sqlite3.Connection,
    state: AggregationState,
) -> int:
    """Merge authorized human EMA medicines absent from openFDA into SQLite."""
    if isinstance(ema_payload, dict):
        for candidate in ("data", "medicines", "results", "items"):
            if isinstance(ema_payload.get(candidate), list):
                ema_payload = ema_payload[candidate]
                break

    if not isinstance(ema_payload, list) or not ema_payload:
        raise ValueError("EMA medicines JSON payload is empty or not a list")

    sample_dicts = [x for x in ema_payload[:25] if isinstance(x, dict)]
    if not sample_dicts:
        raise ValueError("EMA medicines JSON payload contains no object entries")

    has_expected_schema = any(
        _get_ci_field(
            item,
            (
                "active_substance",
                "active substance",
                "international_non_proprietary_name_common_name",
                "name_of_medicine",
                "medicine_name",
                "medicine name",
            ),
        )
        for item in sample_dicts
    )
    if not has_expected_schema:
        raise ValueError("EMA medicines JSON schema unrecognized")

    ema_grouped: dict[str, dict[str, Any]] = {}
    ema_brands: dict[str, dict[str, str]] = {}

    for item in ema_payload:
        if not isinstance(item, dict):
            continue

        category = _get_ci_field(item, ("category",)).casefold()
        if category != "human":
            continue

        status = _get_ci_field(
            item,
            ("medicine_status", "authorisation_status", "authorization_status", "status"),
        ).casefold()
        if status not in {"authorised", "authorized"}:
            continue

        active_substance = _get_ci_field(
            item,
            (
                "active_substance",
                "active substance",
                "international_non_proprietary_name_common_name",
                "inn_common_name",
            ),
        )
        if not active_substance:
            continue

        generic_key = normalize_generic_key(active_substance)
        if not generic_key:
            continue

        # Skip any active substance already represented in openFDA.
        if generic_key in state.best_scores or generic_key in state.known_substances:
            continue

        medicine_name = _get_ci_field(
            item,
            ("name_of_medicine", "medicine_name", "medicine name"),
        )
        indication = _get_ci_field(
            item,
            ("therapeutic_indication", "therapeutic indication"),
        )
        pharm_group = _get_ci_field(
            item,
            (
                "pharmacotherapeutic_group_human",
                "pharmacotherapeutic_group",
                "pharmacotherapeutic group (human)",
                "pharmacotherapeutic group",
            ),
        )
        source_url = _get_ci_field(
            item,
            ("medicine_url", "url", "epar_url"),
        )
        effective_raw = _get_ci_field(
            item,
            (
                "last_updated_date",
                "revision_date",
                "marketing_authorisation_date",
                "first_published_date",
            ),
        )

        brand_map = ema_brands.setdefault(generic_key, {})
        if medicine_name:
            cleaned_brand = _collapse_spaces(medicine_name)
            brand_map[cleaned_brand.casefold()] = cleaned_brand

        renal_text = extract_renal_impairment_text(
            {"indications_and_usage": indication}
        )
        if not renal_text and indication and RENAL_KEYWORD_PATTERN.search(indication):
            renal_text = f"[Therapeutic Indication]\n{indication}"

        candidate_row = {
            "generic_key": generic_key,
            "generic_name": format_display_name(active_substance),
            "brand_names": "",
            "substance_names": _collapse_spaces(active_substance),
            "pharm_class": _collapse_spaces(pharm_group),
            "route": "",
            "product_type": "",
            "renal_impairment_text": renal_text,
            "boxed_warning": "",
            "indications_and_usage": indication,
            "dosage_and_administration": "",
            "use_in_specific_populations": "",
            "contraindications": "",
            "warnings_and_cautions": "",
            "drug_interactions": "",
            "adverse_reactions": "",
            "pregnancy_and_lactation": "",
            "clinical_pharmacology": "",
            "source": "EMA",
            "effective_date": format_effective_date(effective_raw),
            "set_id": "",
            "source_url": source_url,
        }

        existing = ema_grouped.get(generic_key)
        if existing is None or len(indication) > len(existing["indications_and_usage"]):
            ema_grouped[generic_key] = candidate_row

    added = 0
    for generic_key, row in ema_grouped.items():
        brands_sorted = sorted(
            ema_brands.get(generic_key, {}).values(),
            key=str.casefold,
        )
        row["brand_names"] = " | ".join(brands_sorted)
        conn.execute(UPSERT_DRUG_SQL, row)
        state.best_scores[generic_key] = (0, 0, len(row["indications_and_usage"]))
        state.register_names(
            generic_key,
            brands_sorted,
            [row["substance_names"]] if row["substance_names"] else [],
        )
        added += 1

    conn.commit()
    return added


def fetch_and_merge_ema(
    session: requests.Session,
    conn: sqlite3.Connection,
    state: AggregationState,
    ema_url: str = EMA_MEDICINES_JSON_URL,
    timeout: int = 30,
) -> bool:
    """Attempt non-fatal EMA enrichment; return True on success, False on failure."""
    try:
        LOGGER.info("Fetching optional EMA medicines JSON from %s", ema_url)
        response = session.get(ema_url, timeout=timeout)
        response.raise_for_status()
        payload = response.json()
        added = merge_ema_records(payload, conn, state)
        LOGGER.info("EMA enrichment succeeded: added %d unique human medicines", added)
        return True
    except Exception as exc:  # noqa: BLE001
        LOGGER.warning(
            "Optional EMA enrichment unavailable or schema changed (%s); "
            "continuing with ema_included=false",
            exc,
        )
        return False


def _validate_str_or_str_list(value: Any, field_name: str, idx: int) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        cleaned = _collapse_spaces(value)
        return [cleaned] if cleaned else []
    if isinstance(value, list) and all(isinstance(v, str) for v in value):
        return _dedupe_strings(value)
    raise ValueError(
        f"extra_drugs.json entry #{idx} field '{field_name}' must be a string or list of strings"
    )


def load_and_validate_extra_drugs(extra_drugs_path: Path) -> list[dict[str, Any]]:
    """Strictly validate optional data/extra_drugs.json entries."""
    if not extra_drugs_path.exists():
        return []

    raw_text = extra_drugs_path.read_text(encoding="utf-8")
    data = json.loads(raw_text)
    if not isinstance(data, list):
        raise ValueError(f"{extra_drugs_path} must contain a JSON array")

    validated: list[dict[str, Any]] = []
    for idx, entry in enumerate(data):
        if not isinstance(entry, dict):
            raise ValueError(f"extra_drugs.json entry #{idx} must be a JSON object")

        unknown_keys = set(entry.keys()) - EXTRA_DRUG_ALLOWED_KEYS
        if unknown_keys:
            raise ValueError(
                f"extra_drugs.json entry #{idx} contains unsupported keys: "
                f"{sorted(unknown_keys)}"
            )

        generic_name_raw = entry.get("generic_name")
        if not isinstance(generic_name_raw, str) or not generic_name_raw.strip():
            raise ValueError(
                f"extra_drugs.json entry #{idx} requires non-empty string 'generic_name'"
            )
        generic_key = normalize_generic_key(generic_name_raw)
        if not generic_key:
            raise ValueError(
                f"extra_drugs.json entry #{idx} has invalid 'generic_name'"
            )

        source_url = entry.get("source_url")
        if not isinstance(source_url, str) or not source_url.strip().startswith(
            ("http://", "https://")
        ):
            raise ValueError(
                f"extra_drugs.json entry #{idx} requires an official http(s) 'source_url'"
            )

        str_fields = (
            "boxed_warning",
            "indications_and_usage",
            "dosage_and_administration",
            "use_in_specific_populations",
            "contraindications",
            "warnings_and_cautions",
            "drug_interactions",
            "adverse_reactions",
            "pregnancy_and_lactation",
            "clinical_pharmacology",
            "renal_impairment_text",
            "product_type",
            "effective_date",
            "set_id",
            "source",
        )
        cleaned_str: dict[str, str] = {}
        for fname in str_fields:
            val = entry.get(fname, "")
            if val is None:
                val = ""
            if not isinstance(val, str):
                raise ValueError(
                    f"extra_drugs.json entry #{idx} field '{fname}' must be a string"
                )
            cleaned_str[fname] = val.strip()

        if (
            not cleaned_str["dosage_and_administration"]
            and not cleaned_str["indications_and_usage"]
        ):
            raise ValueError(
                f"extra_drugs.json entry #{idx} requires 'dosage_and_administration' "
                "or 'indications_and_usage'"
            )

        if cleaned_str["product_type"] not in {"", "Prescription", "OTC"}:
            raise ValueError(
                f"extra_drugs.json entry #{idx} 'product_type' must be "
                "'Prescription', 'OTC', or empty"
            )

        if cleaned_str["effective_date"] and not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}", cleaned_str["effective_date"]
        ):
            raise ValueError(
                f"extra_drugs.json entry #{idx} 'effective_date' must be YYYY-MM-DD"
            )

        brand_list = _validate_str_or_str_list(entry.get("brand_names"), "brand_names", idx)
        substance_list = _validate_str_or_str_list(
            entry.get("substance_names"), "substance_names", idx
        )
        pharm_class_list = _validate_str_or_str_list(
            entry.get("pharm_class"), "pharm_class", idx
        )
        route_list = _validate_str_or_str_list(entry.get("route"), "route", idx)

        renal_text = cleaned_str["renal_impairment_text"]
        if not renal_text:
            renal_text = extract_renal_impairment_text(
                {
                    "use_in_specific_populations": cleaned_str["use_in_specific_populations"],
                    "dosage_and_administration": cleaned_str["dosage_and_administration"],
                    "warnings_and_cautions": cleaned_str["warnings_and_cautions"],
                    "contraindications": cleaned_str["contraindications"],
                    "clinical_pharmacology": cleaned_str["clinical_pharmacology"],
                }
            )

        validated.append(
            {
                "row": {
                    "generic_key": generic_key,
                    "generic_name": format_display_name(generic_name_raw),
                    "brand_names": " | ".join(brand_list),
                    "substance_names": " | ".join(substance_list),
                    "pharm_class": " | ".join(pharm_class_list),
                    "route": " | ".join(route_list),
                    "product_type": cleaned_str["product_type"],
                    "renal_impairment_text": renal_text,
                    "boxed_warning": cleaned_str["boxed_warning"],
                    "indications_and_usage": cleaned_str["indications_and_usage"],
                    "dosage_and_administration": cleaned_str["dosage_and_administration"],
                    "use_in_specific_populations": cleaned_str["use_in_specific_populations"],
                    "contraindications": cleaned_str["contraindications"],
                    "warnings_and_cautions": cleaned_str["warnings_and_cautions"],
                    "drug_interactions": cleaned_str["drug_interactions"],
                    "adverse_reactions": cleaned_str["adverse_reactions"],
                    "pregnancy_and_lactation": cleaned_str["pregnancy_and_lactation"],
                    "clinical_pharmacology": cleaned_str["clinical_pharmacology"],
                    "source": cleaned_str["source"] or "Verified Extra",
                    "effective_date": cleaned_str["effective_date"],
                    "set_id": cleaned_str["set_id"],
                    "source_url": source_url.strip(),
                },
                "brand_list": brand_list,
                "substance_list": substance_list,
            }
        )

    return validated


def merge_extra_drugs(
    validated_entries: Sequence[dict[str, Any]],
    conn: sqlite3.Connection,
    state: AggregationState,
) -> int:
    """Insert verified extra monographs not already present in the database."""
    added = 0
    for item in validated_entries:
        row = item["row"]
        generic_key = row["generic_key"]
        if generic_key in state.best_scores:
            LOGGER.info(
                "Skipping extra_drugs entry '%s': already present from official source",
                generic_key,
            )
            continue
        conn.execute(UPSERT_DRUG_SQL, row)
        state.best_scores[generic_key] = (0, 0, len(row["dosage_and_administration"]))
        state.register_names(generic_key, item["brand_list"], item["substance_list"])
        added += 1

    if added:
        conn.commit()
    return added


def finalize_database(
    conn: sqlite3.Connection,
    state: AggregationState,
    *,
    db_version: str,
    fda_last_updated: str,
    generated_at_utc: str,
) -> int:
    """Apply aggregated brand/substance names, build FTS5 & db_meta, VACUUM & ANALYZE."""
    update_rows: list[tuple[str, str, str]] = []
    for generic_key in state.best_scores:
        brand_names = " | ".join(
            sorted(state.brands.get(generic_key, {}).values(), key=str.casefold)
        )
        substance_names = " | ".join(
            sorted(state.substances.get(generic_key, {}).values(), key=str.casefold)
        )
        update_rows.append((brand_names, substance_names, generic_key))

    conn.executemany(
        "UPDATE drugs SET brand_names = ?, substance_names = ? WHERE generic_key = ?",
        update_rows,
    )
    conn.commit()

    (drug_count,) = conn.execute("SELECT COUNT(*) FROM drugs").fetchone()

    conn.execute("DROP TABLE IF EXISTS drugs_fts;")
    conn.execute(DRUGS_FTS_SQL)
    conn.execute("INSERT INTO drugs_fts(drugs_fts) VALUES('rebuild');")

    meta_rows = [
        ("schema_version", str(SCHEMA_VERSION)),
        ("db_version", db_version),
        ("fda_last_updated", fda_last_updated),
        ("drug_count", str(drug_count)),
        ("generated_at_utc", generated_at_utc),
    ]
    conn.executemany(
        "INSERT OR REPLACE INTO db_meta (key, value) VALUES (?, ?)",
        meta_rows,
    )
    conn.commit()

    # Switch back to standard rollback journal mode before VACUUM so the shipped
    # SQLite artifact is completely self-contained.
    conn.execute("PRAGMA journal_mode = DELETE;")
    conn.execute("PRAGMA synchronous = FULL;")
    conn.execute("VACUUM;")
    conn.execute("ANALYZE;")
    return int(drug_count)


def run_integrity_gate(
    db_path: Path,
    *,
    min_drugs: int = DEFAULT_MIN_DRUGS,
    required_drugs: Sequence[str] = REQUIRED_REFERENCE_DRUGS,
) -> None:
    """Run strict SQLite, row-count, clinical spot-check, and FTS5 verification gates."""
    conn = sqlite3.connect(str(db_path))
    try:
        # 1. SQLite integrity check must return exactly "ok".
        integrity_rows = conn.execute("PRAGMA integrity_check;").fetchall()
        if integrity_rows != [("ok",)]:
            raise IntegrityGateError(
                f"PRAGMA integrity_check failed: {integrity_rows!r}"
            )

        # 2. Minimum drug count threshold.
        (drug_count,) = conn.execute("SELECT COUNT(*) FROM drugs;").fetchone()
        if drug_count < min_drugs:
            raise IntegrityGateError(
                f"Drug count gate failed: found {drug_count} drugs, "
                f"minimum required is {min_drugs}"
            )

        # 3. Salt-aware critical reference drug spot check with non-empty dosage and renal text.
        missing_or_incomplete: list[str] = []
        for drug in required_drugs:
            pattern = f"%{drug.lower()}%"
            (match_count,) = conn.execute(
                """
                SELECT COUNT(*)
                FROM drugs
                WHERE (LOWER(generic_key) LIKE ? OR LOWER(substance_names) LIKE ?)
                  AND TRIM(COALESCE(dosage_and_administration, '')) != ''
                  AND TRIM(COALESCE(renal_impairment_text, '')) != ''
                """,
                (pattern, pattern),
            ).fetchone()
            if match_count < 1:
                missing_or_incomplete.append(drug)

        if missing_or_incomplete:
            raise IntegrityGateError(
                "Critical reference drug spot-check failed (missing record or empty "
                f"dosage_and_administration / renal_impairment_text): "
                f"{', '.join(missing_or_incomplete)}"
            )

        # 4. Verify live FTS5 MATCH search returns results.
        fts_query_term = required_drugs[0] if required_drugs else "meropenem"
        fts_rows = conn.execute(
            """
            SELECT d.id, d.generic_name
            FROM drugs_fts f
            JOIN drugs d ON d.id = f.rowid
            WHERE drugs_fts MATCH ?
            LIMIT 1
            """,
            (fts_query_term,),
        ).fetchall()
        if not fts_rows:
            raise IntegrityGateError(
                f"FTS5 MATCH verification query for '{fts_query_term}' returned 0 rows"
            )

        LOGGER.info(
            "Integrity gate PASSED: integrity=ok, drug_count=%d, "
            "verified_reference_drugs=%d, fts5_match=ok",
            drug_count,
            len(required_drugs),
        )
    finally:
        conn.close()


def compute_sha256(file_path: Path) -> str:
    """Compute lowercase hexadecimal SHA-256 hash by streaming in 1 MB chunks."""
    digest = hashlib.sha256()
    with file_path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def compress_gzip_level9(source_path: Path, dest_path: Path) -> None:
    """Compress source_path into dest_path using gzip level 9 in streaming chunks."""
    with source_path.open("rb") as src, dest_path.open("wb") as raw_out:
        with gzip.GzipFile(
            filename=source_path.name,
            mode="wb",
            compresslevel=9,
            fileobj=raw_out,
            mtime=0,
        ) as gz_out:
            while True:
                chunk = src.read(1024 * 1024)
                if not chunk:
                    break
                gz_out.write(chunk)


def build_download_url(repo: str) -> str:
    cleaned_repo = repo.strip().strip("/")
    if not cleaned_repo or "/" not in cleaned_repo:
        cleaned_repo = DEFAULT_REPO
    return f"https://github.com/{cleaned_repo}/releases/latest/download/{GZ_FILENAME}"


def compress_and_write_manifest(
    *,
    db_path: Path,
    output_dir: Path,
    manifest_root_path: Path,
    db_version: str,
    generated_at_utc: str,
    fda_last_updated: str,
    ema_included: bool,
    drug_count: int,
    repo: str,
) -> dict[str, Any]:
    """Compress the verified database, compute SHA-256 hashes, and write manifest.json."""
    gz_path = output_dir / GZ_FILENAME
    compress_gzip_level9(db_path, gz_path)

    sha256_db = compute_sha256(db_path)
    sha256_gzip = compute_sha256(gz_path)
    uncompressed_size_bytes = db_path.stat().st_size
    compressed_size_bytes = gz_path.stat().st_size

    manifest: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "db_version": db_version,
        "generated_at_utc": generated_at_utc,
        "fda_last_updated": fda_last_updated,
        "ema_included": bool(ema_included),
        "drug_count": int(drug_count),
        "compressed_size_bytes": int(compressed_size_bytes),
        "uncompressed_size_bytes": int(uncompressed_size_bytes),
        "sha256_gzip": sha256_gzip,
        "sha256_db": sha256_db,
        "download_url": build_download_url(repo),
    }

    manifest_json = json.dumps(manifest, indent=2) + "\n"
    manifest_root_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_root_path.write_text(manifest_json, encoding="utf-8")

    dist_manifest_path = output_dir / MANIFEST_FILENAME
    if dist_manifest_path.resolve() != manifest_root_path.resolve():
        shutil.copyfile(manifest_root_path, dist_manifest_path)

    LOGGER.info(
        "Published artifacts: db=%d bytes, gz=%d bytes, sha256_gzip=%s",
        uncompressed_size_bytes,
        compressed_size_bytes,
        sha256_gzip,
    )
    return manifest


def build_database(
    *,
    output_dir: Path,
    manifest_root_path: Path,
    extra_drugs_path: Path,
    min_drugs: int = DEFAULT_MIN_DRUGS,
    repo: str = DEFAULT_REPO,
    skip_ema: bool = False,
    max_partitions: int | None = None,
    inter_partition_delay: float = DEFAULT_INTER_PARTITION_DELAY,
    local_partition_zips: Sequence[Path] | None = None,
    fda_last_updated_override: str | None = None,
    ema_payload_override: Any | None = None,
) -> dict[str, Any]:
    """Execute the full streaming pipeline, safety gate, compression, and manifest generation."""
    now_utc = datetime.now(timezone.utc)
    db_version = now_utc.strftime("%Y.%m.%d")
    generated_at_utc = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    LOGGER.info(
        "Starting offline drug database build (ijson backend=%s, db_version=%s)",
        getattr(ijson, "backend", "unknown"),
        db_version,
    )

    # Validate local extra_drugs.json up front before doing network work.
    extra_entries = load_and_validate_extra_drugs(extra_drugs_path)
    if extra_entries:
        LOGGER.info(
            "Validated %d entries from %s", len(extra_entries), extra_drugs_path
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    db_path = output_dir / DB_FILENAME
    conn = init_database(db_path)
    state = AggregationState()
    ema_included = False
    fda_last_updated = fda_last_updated_override or ""

    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})

    try:
        if local_partition_zips is not None:
            for idx, zip_path in enumerate(local_partition_zips, start=1):
                scanned, accepted = process_openfda_partition_zip(zip_path, conn, state)
                LOGGER.info(
                    "Processed local partition %d/%d (%s): scanned=%d, accepted=%d, unique=%d",
                    idx,
                    len(local_partition_zips),
                    zip_path.name,
                    scanned,
                    accepted,
                    len(state.best_scores),
                )
        else:
            fda_last_updated, partitions = fetch_openfda_partitions(session)
            if max_partitions is not None:
                partitions = partitions[:max_partitions]

            total_parts = len(partitions)
            downloaded_partitions = 0
            with tempfile.TemporaryDirectory(prefix="openfda_part_") as tmp_dir:
                tmp_root = Path(tmp_dir)
                for idx, part in enumerate(partitions, start=1):
                    file_url = part.get("file")
                    if not file_url:
                        LOGGER.warning("Skipping partition %d with missing 'file' URL", idx)
                        continue
                    if downloaded_partitions > 0 and inter_partition_delay > 0:
                        LOGGER.info(
                            "Sleeping %.1fs before downloading partition %d/%d",
                            inter_partition_delay,
                            idx,
                            total_parts,
                        )
                        time.sleep(inter_partition_delay)
                    zip_path = tmp_root / f"partition_{idx:04d}.zip"
                    LOGGER.info(
                        "Downloading partition %d/%d: %s",
                        idx,
                        total_parts,
                        part.get("display_name") or file_url,
                    )
                    try:
                        download_file_streaming(session, file_url, zip_path)
                        downloaded_partitions += 1
                        scanned, accepted = process_openfda_partition_zip(
                            zip_path, conn, state
                        )
                        LOGGER.info(
                            "Finished partition %d/%d: scanned=%d, accepted=%d, unique_generics=%d",
                            idx,
                            total_parts,
                            scanned,
                            accepted,
                            len(state.best_scores),
                        )
                    finally:
                        if zip_path.exists():
                            zip_path.unlink()

        if not skip_ema:
            if ema_payload_override is not None:
                try:
                    merge_ema_records(ema_payload_override, conn, state)
                    ema_included = True
                except Exception as exc:  # noqa: BLE001
                    LOGGER.warning("EMA override failed (%s); ema_included=false", exc)
                    ema_included = False
            else:
                ema_included = fetch_and_merge_ema(session, conn, state, timeout=30)

        if extra_entries:
            added_extra = merge_extra_drugs(extra_entries, conn, state)
            LOGGER.info("Merged %d entries from %s", added_extra, extra_drugs_path)

        drug_count = finalize_database(
            conn,
            state,
            db_version=db_version,
            fda_last_updated=fda_last_updated,
            generated_at_utc=generated_at_utc,
        )
    finally:
        conn.close()
        session.close()

    # Strict automated integrity & clinical safety gate BEFORE compression or manifest.
    run_integrity_gate(db_path, min_drugs=min_drugs)

    return compress_and_write_manifest(
        db_path=db_path,
        output_dir=output_dir,
        manifest_root_path=manifest_root_path,
        db_version=db_version,
        generated_at_utc=generated_at_utc,
        fda_last_updated=fda_last_updated,
        ema_included=ema_included,
        drug_count=drug_count,
        repo=repo,
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build the official zero-AI offline drug SQLite database."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("dist"),
        help="Directory for my_nephro_drugs.db, .db.gz, and dist/manifest.json",
    )
    parser.add_argument(
        "--manifest-path",
        type=Path,
        default=Path(MANIFEST_FILENAME),
        help="Path for the repository root manifest.json",
    )
    parser.add_argument(
        "--extra-drugs",
        type=Path,
        default=Path("data/extra_drugs.json"),
        help="Path to optional schema-validated extra monographs JSON file",
    )
    parser.add_argument(
        "--min-drugs",
        type=int,
        default=DEFAULT_MIN_DRUGS,
        help=f"Minimum drug count required by the safety gate (default: {DEFAULT_MIN_DRUGS})",
    )
    parser.add_argument(
        "--repo",
        type=str,
        default=os.environ.get("GITHUB_REPOSITORY", DEFAULT_REPO),
        help="GitHub owner/repo used to construct download_url",
    )
    parser.add_argument(
        "--skip-ema",
        action="store_true",
        help="Skip optional EMA enrichment",
    )
    parser.add_argument(
        "--max-partitions",
        type=int,
        default=None,
        help="Optional limit on openFDA partitions to process (for debugging only)",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    args = parse_args(argv)
    try:
        build_database(
            output_dir=args.output_dir,
            manifest_root_path=args.manifest_path,
            extra_drugs_path=args.extra_drugs,
            min_drugs=args.min_drugs,
            repo=args.repo,
            skip_ema=args.skip_ema,
            max_partitions=args.max_partitions,
        )
        return 0
    except Exception as exc:  # noqa: BLE001
        LOGGER.error("Build aborted: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
