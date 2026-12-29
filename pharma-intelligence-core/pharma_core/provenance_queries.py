"""Rolled-up cross-source provenance queries across clinical_drug_id equivalents."""

from __future__ import annotations

from typing import Any, Sequence

from pharma_core.normalization import parse_uuid_or_none


class ProvenanceQueriesMixin:
    """Mixin providing rolled-up 1mg, ABDM, SNOMED CT, and hospital source IDs."""

    def fetch_rolled_up_provenance(
        self,
        *,
        tenant_id: str,
        user_subject: str,
        presentation_ids: Sequence[str] = (),
        clinical_drug_ids: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Return rolled-up 1mg, ABDM, SNOMED CT, and hospital source IDs keyed by clinical_drug_id and presentation_id."""
        valid_pids = sorted({p for raw in presentation_ids if (p := parse_uuid_or_none(str(raw)))})
        valid_cids = sorted({c for raw in clinical_drug_ids if (c := parse_uuid_or_none(str(raw)))})
        if not valid_pids and not valid_cids:
            return {"by_clinical_drug": {}, "pres_to_cd": {}}

        pres_to_cd: dict[str, str] = {}
        if valid_pids:
            p_rows = self._q(
                f"""
                SELECT presentation_id::text AS presentation_id, clinical_drug_id::text AS clinical_drug_id
                FROM {self.g}.presentations
                WHERE presentation_id = ANY(%s::uuid[])
                """,
                (valid_pids,),
                tenant_id=tenant_id,
                user_subject=user_subject,
            )
            for row in p_rows:
                pid = str(row.get("presentation_id") or "")
                cid = str(row.get("clinical_drug_id") or "")
                if pid and cid:
                    pres_to_cd[pid] = cid
                    if cid not in valid_cids:
                        valid_cids.append(cid)

        if not valid_cids:
            return {"by_clinical_drug": {}, "pres_to_cd": pres_to_cd}

        cd_rows = self._q(
            f"""
            SELECT
                cd.clinical_drug_id::text AS clinical_drug_id,
                cd.abdm_generic_sctid::text AS abdm_generic_sctid,
                df.snomed_sctid::text AS snomed_dose_form_sctid,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT i.snomed_sctid::text), NULL) AS snomed_ingredient_sctids,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT r.snomed_sctid::text), NULL) AS snomed_route_sctids
            FROM {self.g}.clinical_drugs cd
            LEFT JOIN {self.g}.dose_forms df ON df.dose_form_id = cd.dose_form_id
            LEFT JOIN {self.g}.clinical_drug_ingredients cdi ON cdi.clinical_drug_id = cd.clinical_drug_id
            LEFT JOIN {self.g}.ingredients i ON i.ingredient_id = cdi.ingredient_id
            LEFT JOIN {self.g}.clinical_drug_routes cdr ON cdr.clinical_drug_id = cd.clinical_drug_id
            LEFT JOIN {self.g}.routes_of_administration r ON r.route_id = cdr.route_id
            WHERE cd.clinical_drug_id = ANY(%s::uuid[])
            GROUP BY cd.clinical_drug_id, cd.abdm_generic_sctid, df.snomed_sctid
            """,
            (valid_cids,),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

        rollup_rows = self._q(
            f"""
            SELECT
                p.clinical_drug_id::text AS clinical_drug_id,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT bd.abdm_brand_sctid::text), NULL) AS abdm_brand_sctids,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT CASE WHEN s.source_code = 'tata_1mg' THEN so.legacy_medicine_id END), NULL) AS tata_1mg_ids,
                ARRAY_REMOVE(ARRAY_AGG(DISTINCT hf.local_drug_code), NULL) AS hospital_local_drug_codes
            FROM {self.g}.presentations p
            LEFT JOIN {self.g}.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
            LEFT JOIN {self.g}.source_offers so
              ON so.presentation_id = p.presentation_id
             AND {self.g}.fn_can_access_source(so.source_id, so.data_classification)
            LEFT JOIN {self.g}.sources s ON s.source_id = so.source_id
            LEFT JOIN {self.g}.hospital_formulary hf
              ON hf.presentation_id = p.presentation_id
             AND hf.tenant_id = %s::uuid
            WHERE p.clinical_drug_id = ANY(%s::uuid[])
            GROUP BY p.clinical_drug_id
            """,
            (tenant_id, valid_cids),
            tenant_id=tenant_id,
            user_subject=user_subject,
        )

        by_cd: dict[str, dict[str, Any]] = {}
        for row in cd_rows:
            cid = str(row.get("clinical_drug_id") or "")
            if not cid:
                continue
            entry: dict[str, Any] = {}
            if row.get("abdm_generic_sctid"):
                entry["abdm_generic_sctid"] = str(row["abdm_generic_sctid"])
            if row.get("snomed_dose_form_sctid"):
                entry["snomed_dose_form_sctid"] = str(row["snomed_dose_form_sctid"])
            ing_sctids = sorted({str(x) for x in (row.get("snomed_ingredient_sctids") or []) if x})[:10]
            if ing_sctids:
                entry["snomed_ingredient_sctids"] = ing_sctids
            route_sctids = sorted({str(x) for x in (row.get("snomed_route_sctids") or []) if x})[:10]
            if route_sctids:
                entry["snomed_route_sctids"] = route_sctids
            by_cd[cid] = entry

        for row in rollup_rows:
            cid = str(row.get("clinical_drug_id") or "")
            if not cid:
                continue
            entry = by_cd.setdefault(cid, {})
            brand_sctids = sorted({str(x) for x in (row.get("abdm_brand_sctids") or []) if x})[:10]
            if brand_sctids:
                entry["abdm_brand_sctids"] = brand_sctids
                entry.setdefault("abdm_brand_sctid", brand_sctids[0])
            onemg_ids = sorted({str(x) for x in (row.get("tata_1mg_ids") or []) if x})[:10]
            if onemg_ids:
                entry["tata_1mg_ids"] = onemg_ids
                entry.setdefault("tata_1mg_id", onemg_ids[0])
            hosp_codes = sorted({str(x) for x in (row.get("hospital_local_drug_codes") or []) if x})[:10]
            if hosp_codes:
                entry["hospital_local_drug_codes"] = hosp_codes
                entry.setdefault("hospital_local_drug_code", hosp_codes[0])

        return {"by_clinical_drug": by_cd, "pres_to_cd": pres_to_cd}
