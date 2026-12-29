"""Fast offline unit tests for scripts/build_db.py (zero network required)."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock
import zipfile

import requests

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts import build_db  # noqa: E402


def _make_openfda_record(
    *,
    generic_name: list[str],
    brand_name: list[str],
    substance_name: list[str],
    product_type: list[str] | None = None,
    pharm_class_epc: list[str] | None = None,
    pharm_class_moa: list[str] | None = None,
    route: list[str] | None = None,
    effective_time: str = "20250115",
    set_id: str = "11111111-2222-3333-4444-555555555555",
    dosage: list[str] | None = None,
    indications: list[str] | None = None,
    specific_pop: list[str] | None = None,
    contraindications: list[str] | None = None,
    warnings: list[str] | None = None,
    interactions: list[str] | None = None,
    adverse: list[str] | None = None,
    pregnancy: list[str] | None = None,
    lactation: list[str] | None = None,
    pharmacology: list[str] | None = None,
    boxed_warning: list[str] | None = None,
) -> dict:
    record: dict = {
        "set_id": set_id,
        "effective_time": effective_time,
        "openfda": {
            "generic_name": generic_name,
            "brand_name": brand_name,
            "substance_name": substance_name,
            "product_type": product_type or ["HUMAN PRESCRIPTION DRUG"],
            "pharm_class_epc": pharm_class_epc or [],
            "pharm_class_moa": pharm_class_moa or [],
            "route": route or ["ORAL"],
        },
    }
    if dosage is not None:
        record["dosage_and_administration"] = dosage
    if indications is not None:
        record["indications_and_usage"] = indications
    if specific_pop is not None:
        record["use_in_specific_populations"] = specific_pop
    if contraindications is not None:
        record["contraindications"] = contraindications
    if warnings is not None:
        record["warnings_and_cautions"] = warnings
    if interactions is not None:
        record["drug_interactions"] = interactions
    if adverse is not None:
        record["adverse_reactions"] = adverse
    if pregnancy is not None:
        record["pregnancy"] = pregnancy
    if lactation is not None:
        record["lactation"] = lactation
    if pharmacology is not None:
        record["clinical_pharmacology"] = pharmacology
    if boxed_warning is not None:
        record["boxed_warning"] = boxed_warning
    return record


def _write_openfda_zip(zip_path: Path, records: list[dict], member_name: str = "part.json") -> Path:
    payload = {"meta": {"last_updated": "2026-12-01"}, "results": records}
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, json.dumps(payload))
    return zip_path


def _reference_six_drug_records() -> list[dict]:
    """Synthetic fixture covering all 6 critical nephrology reference drugs (including salt forms)."""
    return [
        # 1. Meropenem
        _make_openfda_record(
            generic_name=["MEROPENEM"],
            brand_name=["Merrem IV"],
            substance_name=["MEROPENEM"],
            pharm_class_epc=["Carbapenem Antibacterial [EPC]"],
            route=["INTRAVENOUS"],
            effective_time="20250601",
            set_id="meropenem-set-id-001",
            indications=["Indicated for complicated intra-abdominal infections."],
            dosage=[
                "Recommended dose is 1 gram every 8 hours by intravenous infusion.\n\n"
                "Patients with creatinine clearance 26 to 50 mL/min should receive recommended dose every 12 hours."
            ],
            specific_pop=[
                "8.1 Pregnancy: Available data are insufficient.\n\n"
                "8.6 Renal Impairment: Dosage adjustment is necessary in patients with CrCl 50 mL/min or less; limited data exist for hemodialysis."
            ],
            contraindications=["Known hypersensitivity to carbapenems."],
            warnings=["Seizures have been reported, especially in patients with renal impairment."],
            interactions=["Concomitant valproic acid reduces serum valproic acid concentrations."],
            pharmacology=["Approximately 70% of the administered dose is excreted unchanged by the kidney."],
        ),
        # 2. Vancomycin (salt form!)
        _make_openfda_record(
            generic_name=["VANCOMYCIN HYDROCHLORIDE"],
            brand_name=["Vancocin"],
            substance_name=["VANCOMYCIN HYDROCHLORIDE"],
            pharm_class_epc=["Glycopeptide Antibacterial [EPC]"],
            route=["INTRAVENOUS"],
            effective_time="20250510",
            set_id="vancomycin-set-id-002",
            indications=["Indicated for serious staphylococcal infections."],
            dosage=[
                "Initial dose should be no less than 15 mg/kg even in patients with mild to moderate renal insufficiency."
            ],
            specific_pop=[
                "8.6 Renal Impairment: Monitor serum concentrations closely in patients with impaired renal function or on dialysis."
            ],
            warnings=["Nephrotoxicity risk increases with concomitant nephrotoxic agents."],
            interactions=["Aminoglycosides increase nephrotoxicity risk."],
        ),
        # 3. Metformin (salt form! older stub label + richer newer label for dedup test)
        _make_openfda_record(
            generic_name=["  METFORMIN   HYDROCHLORIDE "],
            brand_name=["Glucophage", "Fortamet"],
            substance_name=["METFORMIN HYDROCHLORIDE"],
            effective_time="20200101",
            set_id="metformin-old-stub",
            indications=["Adjunct to diet and exercise for type 2 diabetes mellitus."],
            dosage=["Start 500 mg orally twice daily."],
        ),
        _make_openfda_record(
            generic_name=["METFORMIN HYDROCHLORIDE"],
            brand_name=["Glumetza", "GLUCOPHAGE", "Riomet"],
            substance_name=["METFORMIN HYDROCHLORIDE", "METFORMIN"],
            pharm_class_epc=["Biguanide [EPC]"],
            route=["ORAL"],
            effective_time="20250820",
            set_id="metformin-best-003",
            boxed_warning=["WARNING: LACTIC ACIDOSIS. Postmarketing cases occurred primarily in patients with significant renal impairment."],
            indications=["Indicated to improve glycemic control in adults with type 2 diabetes mellitus."],
            dosage=[
                "Assess renal function prior to initiation.\n\n"
                "Initiation is not recommended in patients with eGFR between 30 and 45 mL/minute/1.73 m2."
            ],
            specific_pop=[
                "8.4 Pediatric Use: Established in pediatric patients aged 10 years and older.\n\n"
                "8.6 Renal Impairment: Metformin is substantially excreted by the kidney, and the risk of metformin accumulation and lactic acidosis increases with the degree of renal impairment."
            ],
            contraindications=["Severe renal impairment (eGFR below 30 mL/min/1.73 m2)."],
            warnings=["Assess eGFR at least annually in all patients taking metformin."],
            interactions=["Carbonic anhydrase inhibitors may increase risk of lactic acidosis."],
            pregnancy=["Published data do not report a clear association with major birth defects."],
            lactation=["Limited published studies report that metformin is present in human milk."],
            pharmacology=["Eliminated unchanged in the urine with tubular secretion."],
        ),
        # 4. Furosemide
        _make_openfda_record(
            generic_name=["FUROSEMIDE"],
            brand_name=["Lasix"],
            substance_name=["FUROSEMIDE"],
            pharm_class_epc=["Loop Diuretic [EPC]"],
            route=["ORAL", "INTRAVENOUS"],
            effective_time="20250401",
            set_id="furosemide-set-id-004",
            indications=["Indicated for treatment of edema associated with congestive heart failure and renal disease."],
            dosage=["Usual initial dose is 20 mg to 80 mg given as a single dose."],
            specific_pop=["8.6 Renal Impairment: Patients with severely reduced GFR may require higher doses; monitor electrolytes closely."],
            contraindications=["Contraindicated in patients with anuria."],
            warnings=["Excessive diuresis may cause dehydration and reversible worsening of kidney function."],
            interactions=["NSAIDs may reduce the natriuretic effect of furosemide."],
        ),
        # 5. Apixaban
        _make_openfda_record(
            generic_name=["APIXABAN"],
            brand_name=["Eliquis"],
            substance_name=["APIXABAN"],
            pharm_class_epc=["Factor Xa Inhibitor [EPC]"],
            route=["ORAL"],
            effective_time="20250712",
            set_id="apixaban-set-id-005",
            indications=["Reduce risk of stroke and systemic embolism in nonvalvular atrial fibrillation."],
            dosage=[
                "Recommended dose is 5 mg orally twice daily.\n\n"
                "In patients with end-stage renal disease (ESRD) maintained on hemodialysis, 5 mg twice daily is recommended unless age >=80 years or weight <=60 kg."
            ],
            specific_pop=[
                "8.6 Renal Impairment: Clinical efficacy and safety studies did not enroll patients with ESRD on dialysis; dosing recommendations are based on pharmacokinetic data."
            ],
            contraindications=["Active pathological bleeding."],
            warnings=["Premature discontinuation increases risk of thrombotic events."],
            interactions=["Strong dual inhibitors of CYP3A4 and P-gp increase apixaban exposure."],
        ),
        # 6. Empagliflozin
        _make_openfda_record(
            generic_name=["EMPAGLIFLOZIN"],
            brand_name=["Jardiance"],
            substance_name=["EMPAGLIFLOZIN"],
            pharm_class_epc=["Sodium-Glucose Cotransporter 2 Inhibitor [EPC]"],
            route=["ORAL"],
            effective_time="20250901",
            set_id="empagliflozin-set-id-006",
            indications=["Reduce risk of sustained decline in eGFR, end-stage kidney disease, and cardiovascular death in adults with chronic kidney disease."],
            dosage=["Recommended dose is 10 mg once daily in the morning; initiation is not recommended for glycemic control if eGFR is less than 30 mL/min/1.73 m2."],
            specific_pop=["8.6 Renal Impairment: Efficacy for glycemic control depends on kidney function and is reduced in patients with eGFR less than 45 mL/min/1.73 m2; not recommended in patients on dialysis."],
            contraindications=["Patients on dialysis."],
            warnings=["Monitor for ketoacidosis and volume depletion."],
            interactions=["Coadministration with diuretics may enhance volume depletion."],
        ),
    ]


class TestBuildDb(unittest.TestCase):
    def test_generic_name_normalization(self) -> None:
        self.assertEqual(
            build_db.normalize_generic_key("  METFORMIN   HYDROCHLORIDE  "),
            "metformin hydrochloride",
        )
        self.assertEqual(
            build_db.normalize_generic_key("Amoxicillin ,  Clavulanate Potassium."),
            "amoxicillin, clavulanate potassium",
        )
        self.assertEqual(
            build_db.normalize_generic_key("Empagliflozin/Metformin Hydrochloride"),
            "empagliflozin / metformin hydrochloride",
        )
        self.assertEqual(
            build_db.normalize_generic_key(["AMOXICILLIN", "CLAVULANATE POTASSIUM"]),
            "amoxicillin, clavulanate potassium",
        )

    def test_verbatim_renal_extraction_preserves_exact_wording_and_deduplicates(self) -> None:
        exact_para_1 = (
            "8.6 Renal Impairment: Metformin is substantially excreted by the kidney; "
            "do not initiate if eGFR is 30 to 45 mL/min/1.73 m2."
        )
        exact_para_2 = (
            "Dosage adjustment is required when creatinine clearance (CrCl) is < 50 mL/min "
            "or during hemodialysis in ESRD."
        )
        non_renal_para = "8.4 Pediatric Use: Safety has been established in children aged 10 years and older."

        sections = {
            "use_in_specific_populations": f"{non_renal_para}\n\n{exact_para_1}",
            "dosage_and_administration": f"Take with meals.\n\n{exact_para_2}",
            # Duplicate of exact_para_1 inside warnings_and_cautions should be deduplicated.
            "warnings_and_cautions": f"{exact_para_1}\n\nMonitor electrolytes.",
            "contraindications": "Contraindicated in end-stage renal disease without dialysis.",
            "clinical_pharmacology": "Elimination depends on GFR and renal insufficiency prolongs half-life.",
        }

        extracted = build_db.extract_renal_impairment_text(sections)

        # Exact verbatim preservation — zero words changed.
        self.assertIn(exact_para_1, extracted)
        self.assertIn(exact_para_2, extracted)
        self.assertIn("Contraindicated in end-stage renal disease without dialysis.", extracted)
        self.assertIn("Elimination depends on GFR and renal insufficiency prolongs half-life.", extracted)

        # Source section headers preserved.
        self.assertIn("[Use in Specific Populations]", extracted)
        self.assertIn("[Dosage and Administration]", extracted)
        self.assertIn("[Contraindications]", extracted)
        self.assertIn("[Clinical Pharmacology]", extracted)

        # Deduplicated: exact_para_1 must appear only once, and Warnings header omitted because no new renal para.
        self.assertEqual(extracted.count(exact_para_1), 1)
        self.assertNotIn("[Warnings and Cautions]", extracted)

        # Non-renal paragraphs excluded.
        self.assertNotIn(non_renal_para, extracted)
        self.assertNotIn("Take with meals.", extracted)

    def test_streaming_dedup_brand_aggregation_fts5_and_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            records = _reference_six_drug_records()

            # Add records that MUST be filtered out: veterinary drug & drug lacking core clinical sections.
            records.append(
                _make_openfda_record(
                    generic_name=["CARPROFEN"],
                    brand_name=["Rimadyl"],
                    substance_name=["CARPROFEN"],
                    product_type=["ANIMAL PRESCRIPTION DRUG"],
                    dosage=["Veterinary use only."],
                    indications=["Osteoarthritis in dogs."],
                )
            )
            records.append(
                _make_openfda_record(
                    generic_name=["EMPTY CLINICAL DRUG"],
                    brand_name=["NoText"],
                    substance_name=["EMPTY CLINICAL DRUG"],
                    product_type=["HUMAN PRESCRIPTION DRUG"],
                    dosage=[],
                    indications=[],
                )
            )
            # Add a valid human OTC drug to verify OTC support.
            records.append(
                _make_openfda_record(
                    generic_name=["ACETAMINOPHEN"],
                    brand_name=["Tylenol"],
                    substance_name=["ACETAMINOPHEN"],
                    product_type=["HUMAN OTC DRUG"],
                    route=["ORAL"],
                    effective_time="20250202",
                    set_id="acetaminophen-otc-007",
                    indications=["Temporarily relieves minor aches and pains."],
                    dosage=["Take 2 caplets every 6 hours while symptoms last."],
                )
            )

            # Split across two zipped partitions to verify multi-partition streaming.
            zip_1 = _write_openfda_zip(tmp_path / "part1.zip", records[:4], "part1.json")
            zip_2 = _write_openfda_zip(tmp_path / "part2.zip", records[4:], "part2.json")

            ema_mock = [
                # Authorized human medicine NOT in openFDA -> should be added.
                {
                    "category": "Human",
                    "medicine_status": "Authorised",
                    "active_substance": "Trimetazidine dihydrochloride",
                    "name_of_medicine": "Vastarel MR",
                    "therapeutic_indication": "Add-on therapy for stable angina pectoris; reduce dose in moderate renal impairment.",
                    "pharmacotherapeutic_group_human": "Other cardiac preparations",
                    "medicine_url": "https://www.ema.europa.eu/en/medicines/human/EPAR/vastarel",
                    "last_updated_date": "15/06/2025",
                },
                # Already in openFDA -> must NOT overwrite openFDA monograph.
                {
                    "category": "Human",
                    "medicine_status": "Authorised",
                    "active_substance": "Apixaban",
                    "name_of_medicine": "Eliquis EU",
                    "therapeutic_indication": "EU indication.",
                    "medicine_url": "https://www.ema.europa.eu/en/medicines/human/EPAR/eliquis",
                },
                # Veterinary -> must be ignored.
                {
                    "category": "Veterinary",
                    "medicine_status": "Authorised",
                    "active_substance": "Firocoxib",
                    "name_of_medicine": "Previcox",
                    "therapeutic_indication": "Canine pain.",
                    "medicine_url": "https://www.ema.europa.eu/en/medicines/veterinary/EPAR/previcox",
                },
            ]

            extra_path = tmp_path / "extra_drugs.json"
            extra_path.write_text("[]", encoding="utf-8")

            output_dir = tmp_path / "dist"
            manifest_root = tmp_path / "manifest.json"

            manifest = build_db.build_database(
                output_dir=output_dir,
                manifest_root_path=manifest_root,
                extra_drugs_path=extra_path,
                min_drugs=6,
                repo="moustafaelharery2014/my-nephro-data",
                skip_ema=False,
                local_partition_zips=[zip_1, zip_2],
                fda_last_updated_override="2026-12-01",
                ema_payload_override=ema_mock,
            )

            db_path = output_dir / build_db.DB_FILENAME
            gz_path = output_dir / build_db.GZ_FILENAME
            dist_manifest_path = output_dir / build_db.MANIFEST_FILENAME

            self.assertTrue(db_path.exists())
            self.assertTrue(gz_path.exists())
            self.assertTrue(manifest_root.exists())
            self.assertTrue(dist_manifest_path.exists())
            self.assertEqual(
                manifest_root.read_text(encoding="utf-8"),
                dist_manifest_path.read_text(encoding="utf-8"),
            )

            # Verify exact manifest.json keys and SHA-256 hashes.
            expected_keys = {
                "schema_version",
                "db_version",
                "generated_at_utc",
                "fda_last_updated",
                "ema_included",
                "drug_count",
                "compressed_size_bytes",
                "uncompressed_size_bytes",
                "sha256_gzip",
                "sha256_db",
                "download_url",
            }
            self.assertEqual(set(manifest.keys()), expected_keys)
            self.assertEqual(manifest["schema_version"], 1)
            self.assertEqual(manifest["fda_last_updated"], "2026-12-01")
            self.assertTrue(manifest["ema_included"])
            self.assertEqual(manifest["drug_count"], 8)  # 6 Rx + 1 OTC + 1 EMA
            self.assertEqual(
                manifest["download_url"],
                "https://github.com/moustafaelharery2014/my-nephro-data/releases/latest/download/my_nephro_drugs.db.gz",
            )

            actual_db_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()
            actual_gz_sha = hashlib.sha256(gz_path.read_bytes()).hexdigest()
            self.assertEqual(manifest["sha256_db"], actual_db_sha)
            self.assertEqual(manifest["sha256_gzip"], actual_gz_sha)
            self.assertEqual(manifest["uncompressed_size_bytes"], db_path.stat().st_size)
            self.assertEqual(manifest["compressed_size_bytes"], gz_path.stat().st_size)

            # Verify gzip decompresses byte-for-byte to the SQLite DB.
            with gzip.open(gz_path, "rb") as gz_in:
                self.assertEqual(gz_in.read(), db_path.read_bytes())

            # Inspect SQLite contents, deduplication, brand aggregation, metadata, and FTS5.
            conn = sqlite3.connect(str(db_path))
            conn.row_factory = sqlite3.Row
            try:
                # Veterinary and empty-clinical drugs were filtered out.
                keys = {
                    row["generic_key"]
                    for row in conn.execute("SELECT generic_key FROM drugs").fetchall()
                }
                self.assertNotIn("carprofen", keys)
                self.assertNotIn("empty clinical drug", keys)
                self.assertIn("acetaminophen", keys)
                self.assertIn("trimetazidine dihydrochloride", keys)

                # Metformin kept richer/newer monograph AND aggregated ALL unique brand names.
                met = conn.execute(
                    "SELECT * FROM drugs WHERE generic_key = ?",
                    ("metformin hydrochloride",),
                ).fetchone()
                self.assertIsNotNone(met)
                self.assertEqual(met["set_id"], "metformin-best-003")
                self.assertEqual(met["effective_date"], "2025-08-20")
                self.assertEqual(
                    met["source_url"],
                    "https://dailymed.nlm.nih.gov/dailymed/drugInfo.cfm?setid=metformin-best-003",
                )
                self.assertEqual(met["product_type"], "Prescription")
                self.assertEqual(met["source"], "openFDA")
                brands = [b.strip() for b in met["brand_names"].split(" | ")]
                self.assertEqual(
                    sorted(b.lower() for b in brands),
                    ["fortamet", "glucophage", "glumetza", "riomet"],
                )
                # Mixed-case "Glucophage" preferred over duplicate ALL-CAPS "GLUCOPHAGE".
                self.assertIn("Glucophage", brands)
                self.assertIn("lactic acidosis", met["renal_impairment_text"].lower())
                self.assertIn("human milk", met["pregnancy_and_lactation"].lower())

                # EMA record merged cleanly without overwriting FDA Apixaban.
                apix = conn.execute(
                    "SELECT source, set_id FROM drugs WHERE generic_key = 'apixaban'"
                ).fetchone()
                self.assertEqual(apix["source"], "openFDA")
                self.assertEqual(apix["set_id"], "apixaban-set-id-005")

                trimet = conn.execute(
                    "SELECT * FROM drugs WHERE generic_key = 'trimetazidine dihydrochloride'"
                ).fetchone()
                self.assertEqual(trimet["source"], "EMA")
                self.assertEqual(trimet["brand_names"], "Vastarel MR")
                self.assertEqual(trimet["effective_date"], "2025-06-15")
                self.assertIn("renal impairment", trimet["renal_impairment_text"].lower())

                # Verify FTS5 search by generic name AND by aggregated brand name from older record!
                by_generic = conn.execute(
                    """
                    SELECT d.generic_key
                    FROM drugs_fts f
                    JOIN drugs d ON d.id = f.rowid
                    WHERE drugs_fts MATCH 'vancomycin'
                    """
                ).fetchall()
                self.assertEqual([r["generic_key"] for r in by_generic], ["vancomycin hydrochloride"])

                by_aggregated_brand = conn.execute(
                    """
                    SELECT d.generic_key
                    FROM drugs_fts f
                    JOIN drugs d ON d.id = f.rowid
                    WHERE drugs_fts MATCH 'Fortamet'
                    """
                ).fetchall()
                self.assertEqual(
                    [r["generic_key"] for r in by_aggregated_brand],
                    ["metformin hydrochloride"],
                )

                # Verify db_meta table.
                meta = dict(conn.execute("SELECT key, value FROM db_meta").fetchall())
                self.assertEqual(meta["schema_version"], "1")
                self.assertEqual(meta["fda_last_updated"], "2026-12-01")
                self.assertEqual(meta["drug_count"], "8")
                self.assertTrue(meta["db_version"])
                self.assertTrue(meta["generated_at_utc"])
            finally:
                conn.close()

    def test_integrity_gate_fails_when_drug_count_below_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            zip_path = _write_openfda_zip(
                tmp_path / "part.zip", _reference_six_drug_records()
            )
            extra_path = tmp_path / "extra.json"
            extra_path.write_text("[]", encoding="utf-8")

            with self.assertRaises(build_db.IntegrityGateError) as ctx:
                build_db.build_database(
                    output_dir=tmp_path / "dist",
                    manifest_root_path=tmp_path / "manifest.json",
                    extra_drugs_path=extra_path,
                    min_drugs=50,
                    skip_ema=True,
                    local_partition_zips=[zip_path],
                )
            self.assertIn("Drug count gate failed", str(ctx.exception))
            # Compression and manifest must NOT have been created on gate failure.
            self.assertFalse((tmp_path / "dist" / build_db.GZ_FILENAME).exists())
            self.assertFalse((tmp_path / "manifest.json").exists())

    def test_integrity_gate_fails_when_required_drug_missing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            # Omit apixaban from the fixture.
            records_without_apixaban = [
                r
                for r in _reference_six_drug_records()
                if "APIXABAN" not in r["openfda"]["generic_name"]
            ]
            zip_path = _write_openfda_zip(tmp_path / "part.zip", records_without_apixaban)
            extra_path = tmp_path / "extra.json"
            extra_path.write_text("[]", encoding="utf-8")

            with self.assertRaises(build_db.IntegrityGateError) as ctx:
                build_db.build_database(
                    output_dir=tmp_path / "dist",
                    manifest_root_path=tmp_path / "manifest.json",
                    extra_drugs_path=extra_path,
                    min_drugs=5,
                    skip_ema=True,
                    local_partition_zips=[zip_path],
                )
            self.assertIn("apixaban", str(ctx.exception))

    def test_ema_failure_is_non_fatal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            zip_path = _write_openfda_zip(
                tmp_path / "part.zip", _reference_six_drug_records()
            )
            extra_path = tmp_path / "extra.json"
            extra_path.write_text("[]", encoding="utf-8")

            with mock.patch(
                "scripts.build_db.fetch_and_merge_ema", return_value=False
            ):
                manifest = build_db.build_database(
                    output_dir=tmp_path / "dist",
                    manifest_root_path=tmp_path / "manifest.json",
                    extra_drugs_path=extra_path,
                    min_drugs=6,
                    skip_ema=False,
                    local_partition_zips=[zip_path],
                )
            self.assertFalse(manifest["ema_included"])

            # Also test invalid EMA payload directly inside build_database.
            manifest_bad_schema = build_db.build_database(
                output_dir=tmp_path / "dist2",
                manifest_root_path=tmp_path / "manifest2.json",
                extra_drugs_path=extra_path,
                min_drugs=6,
                skip_ema=False,
                local_partition_zips=[zip_path],
                ema_payload_override=[{"unexpected_column": "broken"}],
            )
            self.assertFalse(manifest_bad_schema["ema_included"])

    def test_extra_drugs_schema_validation_and_merge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)

            # Invalid schema (unknown key) must raise ValueError.
            bad_extra = tmp_path / "bad_extra.json"
            bad_extra.write_text(
                json.dumps([{"generic_name": "Foo", "source_url": "https://example.org", "dosage_and_administration": "10 mg", "hallucinated_key": "nope"}]),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                build_db.load_and_validate_extra_drugs(bad_extra)

            # Valid schema must merge cleanly with auto-extracted renal_impairment_text.
            good_extra = tmp_path / "good_extra.json"
            good_extra.write_text(
                json.dumps(
                    [
                        {
                            "generic_name": "Trimetazidine",
                            "brand_names": ["Vastarel", "Preductal"],
                            "substance_names": ["Trimetazidine dihydrochloride"],
                            "product_type": "Prescription",
                            "dosage_and_administration": "35 mg twice daily. In moderate renal impairment (CrCl 30-60 mL/min), reduce dose to 35 mg once daily.",
                            "contraindications": "Severe renal impairment (creatinine clearance < 30 mL/min).",
                            "effective_date": "2025-03-01",
                            "source_url": "https://www.ema.europa.eu/en/medicines/human/referrals/trimetazidine",
                        }
                    ]
                ),
                encoding="utf-8",
            )
            zip_path = _write_openfda_zip(
                tmp_path / "part.zip", _reference_six_drug_records()
            )
            manifest = build_db.build_database(
                output_dir=tmp_path / "dist",
                manifest_root_path=tmp_path / "manifest.json",
                extra_drugs_path=good_extra,
                min_drugs=7,
                skip_ema=True,
                local_partition_zips=[zip_path],
            )
            self.assertEqual(manifest["drug_count"], 7)

            conn = sqlite3.connect(str(tmp_path / "dist" / build_db.DB_FILENAME))
            conn.row_factory = sqlite3.Row
            try:
                row = conn.execute(
                    "SELECT * FROM drugs WHERE generic_key = 'trimetazidine'"
                ).fetchone()
                self.assertIsNotNone(row)
                self.assertEqual(row["source"], "Verified Extra")
                self.assertEqual(row["brand_names"], "Preductal | Vastarel")
                self.assertIn("CrCl 30-60 mL/min", row["renal_impairment_text"])
                self.assertIn("creatinine clearance < 30 mL/min", row["renal_impairment_text"])
            finally:
                conn.close()

    def _make_mock_response(
        self,
        status_code: int,
        headers: dict[str, str] | None = None,
    ) -> mock.MagicMock:
        resp = mock.MagicMock(spec=requests.Response)
        resp.status_code = status_code
        resp.headers = headers or {}
        if status_code >= 400:
            err = requests.HTTPError(f"{status_code} Error", response=resp)
            resp.raise_for_status.side_effect = err
        else:
            resp.raise_for_status.return_value = None
        return resp

    def test_http_429_retry_with_and_without_retry_after(self) -> None:
        # 1st attempt: 429 without Retry-After -> backoff[0] = 20s
        # 2nd attempt: 429 with Retry-After: 5 -> max(5, 20) = 20s
        # 3rd attempt: 429 with Retry-After: 55 -> max(55, 20) = 55s
        # 4th attempt: 429 with non-numeric Retry-After -> backoff[3] = 90s
        # 5th attempt: 200 OK
        r1 = self._make_mock_response(429)
        r2 = self._make_mock_response(429, {"Retry-After": "5"})
        r3 = self._make_mock_response(429, {"Retry-After": "55"})
        r4 = self._make_mock_response(429, {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"})
        r5 = self._make_mock_response(200)

        session = mock.MagicMock(spec=requests.Session)
        session.get.side_effect = [r1, r2, r3, r4, r5]

        with mock.patch("scripts.build_db.time.sleep") as mock_sleep:
            result = build_db._http_get_with_retries(
                session, "https://download.open.fda.gov/drug/label/part13.zip", stream=True
            )

        self.assertIs(result, r5)
        self.assertEqual(session.get.call_count, 5)
        self.assertEqual(
            [call.args[0] for call in mock_sleep.call_args_list],
            [20, 20, 55, 90],
        )
        for failed_resp in (r1, r2, r3, r4):
            failed_resp.close.assert_called_once()

    def test_http_429_full_backoff_schedule_and_5xx_retries(self) -> None:
        # 5 consecutive 429s without Retry-After followed by 200 on the 6th attempt.
        rate_limited = [self._make_mock_response(429) for _ in range(5)]
        ok_resp = self._make_mock_response(200)
        session = mock.MagicMock(spec=requests.Session)
        session.get.side_effect = [*rate_limited, ok_resp]

        with mock.patch("scripts.build_db.time.sleep") as mock_sleep:
            result = build_db._http_get_with_retries(
                session, "https://download.open.fda.gov/drug/label/part13.zip"
            )

        self.assertIs(result, ok_resp)
        self.assertEqual(session.get.call_count, 6)
        self.assertEqual(
            [call.args[0] for call in mock_sleep.call_args_list],
            [20, 40, 65, 90, 120],
        )

        # Transient 503 + ConnectionError should use the shorter [3, 6, 12, 24, 48] schedule.
        r_503 = self._make_mock_response(503)
        r_ok = self._make_mock_response(200)
        session2 = mock.MagicMock(spec=requests.Session)
        session2.get.side_effect = [r_503, requests.ConnectionError("reset"), r_ok]

        with mock.patch("scripts.build_db.time.sleep") as mock_sleep2:
            result2 = build_db._http_get_with_retries(
                session2, "https://download.open.fda.gov/drug/label/part14.zip"
            )

        self.assertIs(result2, r_ok)
        self.assertEqual(
            [call.args[0] for call in mock_sleep2.call_args_list],
            [3, 6],
        )

    def test_inter_partition_delay_and_user_agent(self) -> None:
        self.assertEqual(
            build_db.USER_AGENT,
            "MyNephroDataBuilder/1.0 (+https://github.com/moustafaelharery2014/my-nephro-data)",
        )
        self.assertEqual(build_db.DEFAULT_INTER_PARTITION_DELAY, 4.0)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            records = _reference_six_drug_records()
            z1 = _write_openfda_zip(tmp_path / "p1.zip", records[:3], "p1.json")
            z2 = _write_openfda_zip(tmp_path / "p2.zip", records[3:], "p2.json")
            extra_path = tmp_path / "extra.json"
            extra_path.write_text("[]", encoding="utf-8")

            fake_partitions = [
                {"file": "https://download.open.fda.gov/p1.zip", "display_name": "p1"},
                {"file": "https://download.open.fda.gov/p2.zip", "display_name": "p2"},
            ]
            source_map = {
                "https://download.open.fda.gov/p1.zip": z1,
                "https://download.open.fda.gov/p2.zip": z2,
            }

            captured_user_agents: list[str] = []

            def fake_download(session: requests.Session, url: str, dest: Path, timeout: int = 180) -> None:
                captured_user_agents.append(str(session.headers.get("User-Agent")))
                dest.write_bytes(source_map[url].read_bytes())

            with (
                mock.patch(
                    "scripts.build_db.fetch_openfda_partitions",
                    return_value=("2026-12-20", fake_partitions),
                ),
                mock.patch(
                    "scripts.build_db.download_file_streaming",
                    side_effect=fake_download,
                ),
                mock.patch("scripts.build_db.time.sleep") as mock_sleep,
            ):
                build_db.build_database(
                    output_dir=tmp_path / "dist",
                    manifest_root_path=tmp_path / "manifest.json",
                    extra_drugs_path=extra_path,
                    min_drugs=6,
                    skip_ema=True,
                )

            self.assertEqual(captured_user_agents, [build_db.USER_AGENT, build_db.USER_AGENT])
            # Exactly one inter-partition sleep of 4.0s between partition 1 and partition 2.
            self.assertEqual([call.args[0] for call in mock_sleep.call_args_list], [4.0])


if __name__ == "__main__":
    unittest.main()
