# Vietnam 63 province boundary data

- Historical boundary vintage: COD-AB v01, 63 ADM1 units; reference date 2020-01-03; valid until the 2025-07-01 administrative reform.
- Source publisher/provenance: Government of Viet Nam / General Statistics Office; OCHA ROAP / HDX COD-AB v01, via geoBoundaries.
- Source mirror used: [FieldMaps COD originals](https://data.fieldmaps.io/cod/originals/vnm.shp.zip).
- Source archive SHA-256: `7bd797108611f0d3d51d6b9743b36ad1ef6eefd89858394c309011bef6066a9c`.
- Coordinate reference system: WGS 84 longitude/latitude (EPSG:4326).
- License: CC BY 3.0 IGO. Attribution: Government of Viet Nam (GSO), OCHA ROAP / HDX COD-AB v01, geoBoundaries; via FieldMaps. Source metadata and the national data catalog identify the 63-unit 2008–2025 snapshot and CC BY 3.0 IGO.
- Changes made for this application: retained ADM1 code/name/date fields; simplified geometry with Shapely `simplify(0.002, preserve_topology=True)` in degree coordinates for browser rendering; preserved all 63 features and all 2,302 polygon parts. This is a display derivative, not a legal boundary product.
- Stable location map: `vietnam-province-crosswalk-63.json`, resolved by unique point-in-polygon match using the frozen project's exact location coordinates. All 63 locations matched one distinct ADM1 code.

Do not interpret the polygon fill as an area-wide observation. Temperature shading represents the associated research location only.
