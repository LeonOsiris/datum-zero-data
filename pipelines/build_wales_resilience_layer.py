"""
pipelines/build_wales_resilience_layer.py
Deterministic zero-token spatial ETL for Datum Zero (Wales).
Downloads Geofabrik's Wales .osm.pbf extract and parses matching nodes
with osmium, preserving existing richer GeoJSON if downloads fail.
"""

import json
import logging
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import geopandas as gpd
import osmium
import requests
from shapely.geometry import LineString, box, mapping

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
    force=True,
)

WALES_BBOX = [-5.5, 51.3, -2.6, 53.5]
GEOFABRIK_PBF_URLS = [
    "https://download.geofabrik.de/europe/united-kingdom/wales-latest.osm.pbf",
    "https://download.geofabrik.de/europe/united-kingdom-latest.osm.pbf",
]
OUTPUT_FILE = Path("dist/wales_resilience_master.geojson")

MINOR_PATH_TYPES = {"footway", "path", "track", "bridleway", "cycleway", "steps"}

VERIFIED_WELSH_REPEATERS: List[Dict[str, Any]] = [
    {
        "id": "COM_GB3AR",
        "name": "GB3AR - Bangor Mountain Radio Repeater",
        "coords": [-4.1262, 53.2214],
        "plainSummary": "Backup emergency two-way radio relay with battery power for when mobile networks fail.",
        "metric": "TX: 145.725 MHz | RX: 145.125 MHz | Offset: -0.6 MHz | CTCSS: 103.5 Hz",
        "action": "2m analog voice repeater (-0.6 MHz shift). Solar + deep-cycle AGM battery backup.",
    },
    {
        "id": "COM_GB3GW",
        "name": "GB3GW - Great Orme Radio Repeater",
        "coords": [-3.8550, 53.3320],
        "plainSummary": "Coastal emergency two-way radio relay covering Conwy Bay, Llandudno, and Anglesey.",
        "metric": "TX: 433.000 MHz | RX: 434.600 MHz | Offset: +1.6 MHz | CTCSS: 103.5 Hz",
        "action": "70cm coastal analog voice repeater (+1.6 MHz shift).",
    },
    {
        "id": "COM_GB3MW",
        "name": "GB3MW - Aberystwyth / Plynlimon Radio Repeater",
        "coords": [-3.9825, 52.4142],
        "plainSummary": "Mid-Wales emergency two-way radio relay covering Cardigan Bay and the Cambrian hills.",
        "metric": "TX: 145.600 MHz | RX: 145.000 MHz | Offset: -0.6 MHz | CTCSS: 77.0 Hz",
        "action": "2m Mid-Wales coastal & Cambrian Mountains repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3RD",
        "name": "GB3RD - Radnor Forest / Mid-Wales Repeater",
        "coords": [-3.1850, 52.2750],
        "plainSummary": "Inland Powys two-way radio relay covering Llandrindod Wells, Rhayader, and the Wye corridor.",
        "metric": "TX: 145.700 MHz | RX: 145.100 MHz | Offset: -0.6 MHz | CTCSS: 77.0 Hz",
        "action": "2m rural Powys repeater (-0.6 MHz shift) bridging central Wales valleys.",
    },
    {
        "id": "COM_GB3WW",
        "name": "GB3WW - Preseli Hills Radio Repeater",
        "coords": [-4.7731, 51.9462],
        "plainSummary": "Wide-area West Wales emergency two-way radio relay atop the Preseli ridge.",
        "metric": "TX: 145.625 MHz | RX: 145.025 MHz | Offset: -0.6 MHz | CTCSS: 77.0 Hz",
        "action": "2m wide-area West Wales repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3SW",
        "name": "GB3SW - Kilvey Hill Radio Repeater (Swansea)",
        "coords": [-3.9167, 51.6247],
        "plainSummary": "Emergency two-way radio relay covering Swansea Bay and the Gower peninsula.",
        "metric": "TX: 145.675 MHz | RX: 145.075 MHz | Offset: -0.6 MHz | CTCSS: 110.9 Hz",
        "action": "2m South Wales coastal & Gower repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3MH",
        "name": "GB3MH - Mynydd Machen Radio Repeater",
        "coords": [-3.1194, 51.5942],
        "plainSummary": "Emergency two-way radio relay serving the Rhondda, Cynon, and Taff valleys.",
        "metric": "TX: 145.650 MHz | RX: 145.050 MHz | Offset: -0.6 MHz | CTCSS: 110.9 Hz",
        "action": "2m repeater serving South Wales valley corridors.",
    },
]

VERIFIED_NRW_GAUGES: List[Dict[str, Any]] = [
    {
        "id": "NRW_GAUGE_GLASLYN",
        "name": "River Glaslyn Flood Gauge (Beddgelert)",
        "coords": [-4.1025, 53.0110],
        "plainSummary": "Tracks river rise from Yr Wyddfa. When high, the A498 valley road floods quickly.",
        "metric": "Alert Stage: 1.65m | Severe Flood: 2.10m | Basin: Eryri South",
        "action": "Monitors southern runoff. Above 1.65m, A498 Aberglaslyn Pass floods; divert via A4085.",
    },
    {
        "id": "NRW_GAUGE_CONWY",
        "name": "River Conwy Flood Gauge (Llanrwst)",
        "coords": [-3.7960, 53.1385],
        "plainSummary": "Tracks fast river flooding at Pont Fawr bridge. Use the higher A470 road in heavy rain.",
        "metric": "Alert Stage: 2.40m | Bridge Overtop: 3.10m | Basin: Conwy",
        "action": "Fast-responding Carneddau spate river. Use eastern A470 high corridor in spate.",
    },
    {
        "id": "NRW_GAUGE_SEVERN_LLANIDLOES",
        "name": "Upper River Severn Flood Gauge (Llanidloes)",
        "coords": [-3.5415, 52.4488],
        "plainSummary": "Tracks rapid Pumlumon headwater surges entering the upper Severn valley.",
        "metric": "Alert Stage: 1.80m | Severe Flood: 2.45m | Basin: Upper Severn",
        "action": "Early warning indicator for Mid-Wales Severn floodplain and A470 low crossings.",
    },
    {
        "id": "NRW_GAUGE_WYE_RHAYADER",
        "name": "River Wye Flood Gauge (Rhayader / Elan Confluence)",
        "coords": [-3.5138, 52.3005],
        "plainSummary": "Monitors fast upland runoff from the Cambrian Mountains and Elan reservoirs.",
        "metric": "Alert Stage: 2.10m | Severe Flood: 2.85m | Basin: Upper Wye",
        "action": "Check river stage before using low valley lanes south toward Builth Wells.",
    },
    {
        "id": "NRW_GAUGE_TEIFI_TREGARON",
        "name": "River Teifi Flood Gauge (Tregaron / Cors Caron)",
        "coords": [-3.9362, 52.2195],
        "plainSummary": "Tracks bog and upland runoff across Cors Caron and the western Cambrian slopes.",
        "metric": "Alert Stage: 1.90m | Severe Flood: 2.50m | Basin: Teifi",
        "action": "Low-lying B4343 valley roads flood early during prolonged westerly rain.",
    },
    {
        "id": "NRW_GAUGE_TYWI_LLANDOVERY",
        "name": "River Tywi Flood Gauge (Llandovery)",
        "coords": [-3.7985, 51.9920],
        "plainSummary": "Monitors southern Cambrian runoff draining past Llyn Brianne into the Tywi valley.",
        "metric": "Alert Stage: 2.30m | Severe Flood: 3.10m | Basin: Tywi",
        "action": "Avoid low floodplain roads along the A4069/A40 corridor during red flood alerts.",
    },
    {
        "id": "NRW_GAUGE_TAFF",
        "name": "River Taff Flood Gauge (Pontypridd)",
        "coords": [-3.3388, 51.6012],
        "plainSummary": "Tracks fast flash-flood surges where the Rhondda and Taff rivers meet.",
        "metric": "Alert Stage: 2.60m | Severe Flood: 3.50m | Basin: Taff / Rhondda",
        "action": "Confluence bottleneck for Rhondda and Taff valleys; severe urban flash-flood velocity.",
    },
]

VERIFIED_CELLULAR_DEAD_ZONES: List[Dict[str, Any]] = [
    {
        "id": "SIG_DEAD_OGWEN",
        "name": "Ogwen Valley — No Mobile Signal",
        "line": [[-4.0560, 53.1680], [-4.0340, 53.1440], [-4.0160, 53.1240], [-3.9880, 53.1120]],
        "buffer_m": 950,
        "plainSummary": "No mobile signal or data in this steep glaciated valley. Download offline maps first.",
        "metric": "4-MNO Blackout | Routing Penalty: W_signal +2.5",
        "action": "Zero mobile reception on valley floor. Use 2m VHF 145.500 MHz or GB3AR.",
    },
    {
        "id": "SIG_DEAD_ELAN_CAMBRIAN",
        "name": "Elan Valley & Elenydd Wilderness — No Mobile Signal",
        "line": [[-3.7850, 52.3680], [-3.7200, 52.3250], [-3.6550, 52.2820], [-3.6040, 52.2480], [-3.5680, 52.2200]],
        "buffer_m": 2200,
        "plainSummary": "Expansive central Wales upland plateau with no mobile signal or 999 voice coverage.",
        "metric": "4-MNO Blackout | Cambrian Plateau | Routing Penalty: W_signal +2.5",
        "action": "Largest continuous cellular dead zone in Mid-Wales. Rely on offline vector maps & VHF.",
    },
    {
        "id": "SIG_DEAD_ABERGWESYN_TYWI",
        "name": "Abergwesyn Pass & Upper Tywi — No Mobile Signal",
        "line": [[-3.7650, 52.1650], [-3.7150, 52.1420], [-3.6620, 52.1260], [-3.6100, 52.1150]],
        "buffer_m": 1600,
        "plainSummary": "Remote mountain pass and forest valley with zero cellular signal for over 18 km.",
        "metric": "4-MNO Blackout | Cambrian South | Routing Penalty: W_signal +2.5",
        "action": "No mobile signal between Tregaron and Llanwrtyd Wells; carry offline maps and spare power.",
    },
    {
        "id": "SIG_DEAD_BERWYN_SPINE",
        "name": "Berwyn Range & Upper Tanat — No Mobile Signal",
        "line": [[-3.4950, 52.9150], [-3.4350, 52.8850], [-3.3750, 52.8600], [-3.3200, 52.8420]],
        "buffer_m": 1400,
        "plainSummary": "Exposed moorland ridge and deep valleys with no reliable mobile reception.",
        "metric": "4-MNO Blackout | Berwyn Uplands | Routing Penalty: W_signal +2.5",
        "action": "Expect complete cellular dropout across high peat moorland.",
    },
]

VERIFIED_MOUNTAIN_CRAG_CLOUDS: List[Dict[str, Any]] = [
    {
        "id": "CRAG_CRIB_GOCH_SNOWDON",
        "name": "Crib Goch & Garnedd Ugain Knife-Edge Ridge",
        "line": [[-4.0635, 53.0768], [-4.0725, 53.0752], [-4.0785, 53.0738], [-4.0763, 53.0685]],
        "buffer_m": 220,
        "plainSummary": "Exposed Grade 1 knife-edge ridge with steep drops on both sides. High hazard in wind or ice.",
        "metric": "MREW High-Frequency Terrain Cluster | 923m–1,085m | Penalty: W_incident +6.0",
        "action": "Unroped scrambling with severe fall exposure. Avoid in strong gusts, low cloud, or winter ice.",
    },
    {
        "id": "CRAG_CADAIR_IDRIS_MINFFORDD",
        "name": "Cadair Idris Summit Escarpment & Craig Cau",
        "line": [[-3.9240, 52.7015], [-3.9080, 52.6995], [-3.8920, 52.6980]],
        "buffer_m": 320,
        "plainSummary": "Sheer glacial headwall cliffs above Llyn Cau; severe disorientation and fall risk in low cloud.",
        "metric": "Aberdyfi / South Snowdonia MRT Cluster | 893m | Penalty: W_incident +6.0",
        "action": "Stay well back from northern cliff edges in mist or high winds.",
    },
    {
        "id": "CRAG_PUMLUMON_BOG_PEAT",
        "name": "Pumlumon Massif & Deep Peat Hags (Cambrian Spine)",
        "line": [[-3.7920, 52.4780], [-3.7680, 52.4660], [-3.7450, 52.4560]],
        "buffer_m": 450,
        "plainSummary": "Pathless upland peat bogs and featureless plateau prone to whiteout navigation loss.",
        "metric": "Mid-Wales SAR Exposure Zone | 752m | Penalty: W_incident +4.5",
        "action": "Follow bearing checkpoints strictly; deep waterlogged peat hags slow movement.",
    },
]

VERIFIED_RURAL_SHELTERS: List[Dict[str, Any]] = [
    {
        "id": "SHELTER_MBA_NANT_SYCHRYD",
        "name": "Nant Syddion / Cambrian Emergency Bothy",
        "coords": [-3.7295, 52.3885],
        "plainSummary": "Unlocked stone mountain refuge for emergency shelter from severe upland weather.",
        "metric": "MBA / Upland Stone Refuge | Unheated Emergency Shelter",
        "action": "For emergency shelter only; carry sleeping bag, stove, and water filter.",
    },
    {
        "id": "SHELTER_MBA_LLUEST_CWM_BACH",
        "name": "Lluest Cwm Bach Mountain Bothy (Elenydd)",
        "coords": [-3.6940, 52.2765],
        "plainSummary": "Remote stone mountain shelter in the heart of the Cambrian Mountains.",
        "metric": "MBA Maintained Bothy | Zero Grid Power",
        "action": "Leave clean and secure; no mobile reception on site.",
    },
    {
        "id": "SHELTER_MBA_CLAERWEN",
        "name": "Claerwen / Teifi Pools Upland Refuge",
        "coords": [-3.7610, 52.2430],
        "plainSummary": "Basic stone upland shelter between Elan Valley and Tregaron.",
        "metric": "Elenydd Wilderness Trust / MBA Refuge",
        "action": "Emergency storm shelter; boil or filter adjacent stream water.",
    },
]


def round_coordinates(coords: Any, precision: int = 5) -> Any:
    if isinstance(coords, (list, tuple)):
        if len(coords) > 0 and isinstance(coords[0], (int, float)):
            return [round(float(c), precision) for c in coords[:2]]
        return [round_coordinates(c, precision) for c in coords]
    return coords


def make_three_ring_cloud_polygons(
    geom_wgs84: Any,
    core_buffer_m: float,
    mid_extra_m: float,
    halo_extra_m: float,
    base_props: Dict[str, Any],
) -> List[Dict[str, Any]]:
    gdf = gpd.GeoDataFrame([{"geometry": geom_wgs84}], crs="EPSG:4326").to_crs(epsg=27700)
    raw_bng = gdf.geometry.iloc[0]

    core_geom = raw_bng.buffer(core_buffer_m, cap_style="round", join_style="round").simplify(
        tolerance=14.0, preserve_topology=True
    )
    mid_geom = raw_bng.buffer(core_buffer_m + mid_extra_m, cap_style="round", join_style="round").simplify(
        tolerance=18.0, preserve_topology=True
    )
    halo_geom = raw_bng.buffer(core_buffer_m + halo_extra_m, cap_style="round", join_style="round").simplify(
        tolerance=22.0, preserve_topology=True
    )

    wales_clip = box(*WALES_BBOX)
    rings = [
        ("halo", f"{base_props['id']}_HALO", halo_geom),
        ("mid", f"{base_props['id']}_MID", mid_geom),
        ("core", base_props["id"], core_geom),
    ]

    out: List[Dict[str, Any]] = []
    for ring_name, fid, bng_geom in rings:
        if bng_geom.is_empty:
            continue
        wgs_geom = (
            gpd.GeoSeries([bng_geom], crs="EPSG:27700")
            .to_crs(epsg=4326)
            .iloc[0]
            .intersection(wales_clip)
        )
        if wgs_geom.is_empty:
            continue
        g_dict = mapping(wgs_geom)
        g_dict["coordinates"] = round_coordinates(g_dict["coordinates"], 4)
        props = dict(base_props)
        props["id"] = fid
        props["cloudRing"] = ring_name
        out.append({"type": "Feature", "geometry": g_dict, "properties": props})
    return out


def build_point_feature(raw_id: str, lon: float, lat: float, tags: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if tags.get("natural") == "spring":
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"RESUPPLY_{raw_id}",
                "name": tags.get("name", "Natural Mountain Spring"),
                "category": "resupply",
                "plainBadge": "NATURAL WATER SPRING",
                "plainSummary": "Natural groundwater spring. Filter or boil for 1 minute before drinking.",
                "categoryLabel": "OSM HYDROLOGY / NATURAL SPRING",
                "accentColor": "#00E5FF",
                "threatWeight": 0.0,
                "primaryMetric": "Gravity Spring Discharge | OSM natural=spring",
                "operationalAction": "Filter with 0.1-micron pump or boil at a rolling boil for 60s.",
            },
        }
    if tags.get("amenity") == "drinking_water" or tags.get("man_made") in ("water_well", "water_tower", "reservoir_covered"):
        is_storage = tags.get("man_made") in ("water_tower", "reservoir_covered")
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"RESUPPLY_{raw_id}",
                "name": tags.get("name", "Covered Water Reservoir / Tower" if is_storage else "Public Drinking Water Tap"),
                "category": "resupply",
                "plainBadge": "WATER RESERVOIR / TOWER" if is_storage else "DRINKING WATER TAP / WELL",
                "plainSummary": "Water supply point. Fill containers early during grid alerts and purify if pressure drops.",
                "categoryLabel": "GRAVITY WATER STORAGE" if is_storage else "POTABLE WATER POINT / WELL",
                "accentColor": "#00E5FF",
                "threatWeight": 0.0,
                "primaryMetric": "Regional Water Storage" if is_storage else "Potable Tap / Well",
                "operationalAction": "Filter or boil 60s before long-term storage.",
            },
        }
    if tags.get("tourism") in ("wilderness_hut", "alpine_hut") or tags.get("amenity") == "shelter":
        if tags.get("shelter_type") in ("public_transport", "shopping_cart", "smoking", "picnic_shelter"):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"BASELINE_{raw_id}",
                "name": tags.get("name", "Rural / Upland Emergency Shelter"),
                "category": "baseline",
                "plainBadge": "EMERGENCY WEATHER SHELTER",
                "plainSummary": "Basic structural shelter from wind and rain in rural or upland terrain.",
                "categoryLabel": "BOTHY / UPLAND SHELTER",
                "accentColor": "#94A3B8",
                "threatWeight": 0.0,
                "primaryMetric": "Unheated Wind/Rain Refuge",
                "operationalAction": "Use for emergency storm shelter; do not rely on unstaffed huts for heat or supplies.",
            },
        }
    if tags.get("amenity") in ("hospital", "clinic"):
        is_hosp = tags.get("amenity") == "hospital"
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"MEDICAL_{raw_id}",
                "name": tags.get("name", "NHS Hospital" if is_hosp else "Rural Medical Clinic"),
                "category": "medical",
                "plainBadge": "HOSPITAL / A&E" if is_hosp else "MEDICAL CLINIC",
                "plainSummary": "Hospital or community medical clinic. Verify emergency opening hours before travel.",
                "categoryLabel": "NHS WALES HOSPITAL" if is_hosp else "NHS / COMMUNITY CLINIC",
                "accentColor": "#10B981",
                "threatWeight": 0.0,
                "primaryMetric": "NHS Wales Acute Facility" if is_hosp else "Primary Care / Community Clinic",
                "operationalAction": "Follow NHS 111 / 999 guidance for urgent care access.",
            },
        }
    if tags.get("emergency") == "defibrillator":
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"MEDICAL_{raw_id}",
                "name": tags.get("name", "Public Heart Defibrillator (AED)"),
                "category": "medical",
                "plainBadge": "DEFIBRILLATOR (AED)",
                "plainSummary": "Community emergency heart defibrillator. Call 999 for the cabinet keypad code.",
                "categoryLabel": "PUBLIC ACCESS DEFIBRILLATOR",
                "accentColor": "#10B981",
                "threatWeight": 0.0,
                "primaryMetric": "Public Access AED | OSM emergency=defibrillator",
                "operationalAction": "Call 999 for cabinet keypad access; follow voice prompts.",
            },
        }
    if tags.get("man_made") == "mast":
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"GRID_DOWN_{raw_id}",
                "name": tags.get("name", "Rural Communications / Telecom Mast"),
                "category": "grid_down",
                "plainBadge": "TELECOM & RADIO MAST",
                "plainSummary": "Telecommunications mast. Backup battery power may be limited during prolonged outages.",
                "categoryLabel": "COMMUNICATIONS TOWER / MAST",
                "accentColor": "#FFB800",
                "threatWeight": 0.0,
                "primaryMetric": "Telecom / Broadcast Mast | Line-of-Sight Reference",
                "operationalAction": "Expect signal drop during extended grid failures.",
            },
        }
    if tags.get("amenity") == "fire_station" or tags.get("emergency") in ("lifeboat_station", "mountain_rescue"):
        if tags.get("emergency") == "lifeboat_station":
            badge, default_name, summary = (
                "RNLI LIFEBOAT STATION",
                "RNLI Coastal Lifeboat Station",
                "Coastal rescue lifeboat station. Call 999 (Coastguard) for sea or tidal emergencies.",
            )
        elif tags.get("emergency") == "mountain_rescue":
            badge, default_name, summary = (
                "MOUNTAIN RESCUE BASE",
                "Mountain Rescue Team Base",
                "Mountain search and rescue base. Call 999 (Police -> Mountain Rescue) in emergencies.",
            )
        else:
            badge, default_name, summary = (
                "FIRE & RESCUE STATION",
                "Fire & Rescue Station",
                "Rural or town fire station (often retained/on-call crewed).",
            )
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"BASELINE_{raw_id}",
                "name": tags.get("name", default_name),
                "category": "baseline",
                "plainBadge": badge,
                "plainSummary": summary,
                "categoryLabel": "STATUTORY EMERGENCY HUB",
                "accentColor": "#94A3B8",
                "threatWeight": 0.0,
                "primaryMetric": "Statutory Emergency Response Hub",
                "operationalAction": "Call 999 in emergencies; stations may be uncrewed between callouts.",
            },
        }
    if tags.get("ford") == "yes":
        hw = str(tags.get("highway", "")).lower()
        if hw in MINOR_PATH_TYPES and not tags.get("name"):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"HAZARDS_{raw_id}",
                "name": tags.get("name", "Rural River Ford Crossing"),
                "category": "hazards",
                "plainBadge": "FLOODING RIVER CROSSING",
                "plainSummary": "Road crosses directly through river water. Impassable after heavy upland rain.",
                "categoryLabel": "VEHICULAR RIVER FORD",
                "accentColor": "#FFB800",
                "threatWeight": 10.0,
                "primaryMetric": "Unmonitored Ford Crossing | Routing Penalty: W_flood +10.0",
                "operationalAction": "Check water depth and flow velocity before crossing; divert during rain.",
            },
        }
    if tags.get("mountain_pass") == "yes":
        ele = tags.get("ele", "")
        ele_note = f" ({ele}m)" if ele else ""
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"HAZARDS_{raw_id}",
                "name": tags.get("name", f"High Mountain Road Pass{ele_note}"),
                "category": "hazards",
                "plainBadge": "EXPOSED MOUNTAIN PASS",
                "plainSummary": "Steep, exposed high-elevation road pass prone to snowdrifts, ice, and gale gusts.",
                "categoryLabel": "HIGHLAND ROAD PINCH POINT",
                "accentColor": "#FFB800",
                "threatWeight": 4.0,
                "primaryMetric": f"Elevation Pinch Point{ele_note} | Winter & Wind Exposure",
                "operationalAction": "First road corridor to close in snow/ice; verify valley bypass route.",
            },
        }
    return None


class WalesResilienceHandler(osmium.SimpleHandler):
    def __init__(self) -> None:
        super().__init__()
        self.features: List[Dict[str, Any]] = []
        self.seen_ids = set()
        self.nodes_seen = 0

    def node(self, n: osmium.osm.Node) -> None:
        self.nodes_seen += 1
        if self.nodes_seen % 1_000_000 == 0:
            logging.info("Scanned %dM PBF nodes (%d matched so far)...", self.nodes_seen // 1_000_000, len(self.features))
        if not n.location.valid():
            return
        lon = float(n.location.lon)
        lat = float(n.location.lat)
        if not (WALES_BBOX[0] <= lon <= WALES_BBOX[2] and WALES_BBOX[1] <= lat <= WALES_BBOX[3]):
            return
        raw_id = f"node_{n.id}"
        if raw_id in self.seen_ids:
            return
        tags = {k: v for k, v in n.tags}
        feat = build_point_feature(raw_id, lon, lat, tags)
        if feat:
            self.seen_ids.add(raw_id)
            self.features.append(feat)


def download_geofabrik_pbf(dest_path: Path) -> bool:
    headers = {"User-Agent": "DatumZero-ETL/2.3 (https://github.com/LeonOsiris/datum-zero-data)"}
    for url in GEOFABRIK_PBF_URLS:
        start = time.monotonic()
        try:
            logging.info("Downloading Geofabrik PBF from %s...", url)
            downloaded = 0
            last_log_mb = 0
            with requests.get(url, headers=headers, stream=True, timeout=(20, 180)) as resp:
                resp.raise_for_status()
                with open(dest_path, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if time.monotonic() - start > 420:
                            raise TimeoutError("PBF download exceeded 420s limit")
                        if chunk:
                            f.write(chunk)
                            downloaded += len(chunk)
                            cur_mb = downloaded // (25 * 1024 * 1024)
                            if cur_mb > last_log_mb:
                                last_log_mb = cur_mb
                                logging.info("Downloaded %.1f MB so far...", downloaded / (1024 * 1024))
            logging.info(
                "Downloaded PBF (%.1f MB) from %s in %.1fs.",
                downloaded / (1024 * 1024),
                url,
                time.monotonic() - start,
            )
            return True
        except Exception as exc:
            logging.warning("Failed to download from %s (%s); trying next URL...", url, exc)
    logging.error("All Geofabrik PBF download URLs failed.")
    return False


def harvest_from_geofabrik_pbf() -> List[Dict[str, Any]]:
    with tempfile.TemporaryDirectory() as tmpdir:
        pbf_path = Path(tmpdir) / "wales-latest.osm.pbf"
        if not download_geofabrik_pbf(pbf_path):
            return []
        handler = WalesResilienceHandler()
        logging.info("Parsing PBF nodes with osmium...")
        start = time.monotonic()
        handler.apply_file(str(pbf_path), locations=False)
        logging.info(
            "Extracted %d OSM point features from %d nodes in %.1fs.",
            len(handler.features),
            handler.nodes_seen,
            time.monotonic() - start,
        )
        return handler.features


def build_static_and_cloud_features() -> List[Dict[str, Any]]:
    features: List[Dict[str, Any]] = []

    for rep in VERIFIED_WELSH_REPEATERS:
        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": rep["coords"]},
            "properties": {
                "id": rep["id"],
                "name": rep["name"],
                "category": "grid_down",
                "plainBadge": "EMERGENCY RADIO RELAY",
                "plainSummary": rep["plainSummary"],
                "categoryLabel": "RSGB AMATEUR REPEATER",
                "accentColor": "#FFB800",
                "threatWeight": 0.0,
                "primaryMetric": rep["metric"],
                "operationalAction": rep["action"],
            },
        })

    for sh in VERIFIED_RURAL_SHELTERS:
        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": sh["coords"]},
            "properties": {
                "id": sh["id"],
                "name": sh["name"],
                "category": "baseline",
                "plainBadge": "EMERGENCY WEATHER SHELTER",
                "plainSummary": sh["plainSummary"],
                "categoryLabel": "MBA / UPLAND BOTHY",
                "accentColor": "#94A3B8",
                "threatWeight": 0.0,
                "primaryMetric": sh["metric"],
                "operationalAction": sh["action"],
            },
        })

    for g in VERIFIED_NRW_GAUGES:
        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": g["coords"]},
            "properties": {
                "id": g["id"],
                "name": g["name"],
                "category": "hazards",
                "plainBadge": "RIVER FLOOD GAUGE",
                "plainSummary": g["plainSummary"],
                "categoryLabel": "NRW RIVER TELEMETRY",
                "accentColor": "#FF3B30",
                "threatWeight": 5.0,
                "primaryMetric": g["metric"],
                "operationalAction": g["action"],
            },
        })

    for dz in VERIFIED_CELLULAR_DEAD_ZONES:
        features.extend(make_three_ring_cloud_polygons(
            LineString(dz["line"]),
            core_buffer_m=float(dz["buffer_m"]),
            mid_extra_m=float(dz["buffer_m"]) * 0.25,
            halo_extra_m=float(dz["buffer_m"]) * 0.55,
            base_props={
                "id": dz["id"],
                "name": dz["name"],
                "category": "grid_down",
                "plainBadge": "NO MOBILE SIGNAL",
                "plainSummary": dz["plainSummary"],
                "categoryLabel": "CELLULAR DEAD ZONE",
                "accentColor": "#FFB800",
                "threatWeight": 2.5,
                "primaryMetric": dz["metric"],
                "operationalAction": dz["action"],
            },
        ))

    for crag in VERIFIED_MOUNTAIN_CRAG_CLOUDS:
        features.extend(make_three_ring_cloud_polygons(
            LineString(crag["line"]),
            core_buffer_m=float(crag["buffer_m"]),
            mid_extra_m=float(crag["buffer_m"]) * 0.30,
            halo_extra_m=float(crag["buffer_m"]) * 0.65,
            base_props={
                "id": crag["id"],
                "name": crag["name"],
                "category": "hazards",
                "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
                "plainSummary": crag["plainSummary"],
                "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
                "accentColor": "#FF3B30",
                "threatWeight": 6.0,
                "primaryMetric": crag["metric"],
                "operationalAction": crag["action"],
            },
        ))

    return features


def z_order_sort_key(feature: Dict[str, Any]) -> int:
    geom_type = feature.get("geometry", {}).get("type", "")
    props = feature.get("properties", {})
    category = props.get("category", "")
    ring = props.get("cloudRing", "")
    if geom_type in ("Polygon", "MultiPolygon"):
        if ring == "halo":
            return 0
        if ring == "mid":
            return 1
        return 2
    if category == "baseline":
        return 3
    if category in ("resupply", "medical"):
        return 4
    if category == "grid_down":
        return 5
    return 6


def existing_feature_count(path: Path) -> int:
    if not path.exists():
        return 0
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        feats = data.get("features", [])
        return len(feats) if isinstance(feats, list) else 0
    except Exception:
        return 0


def main() -> None:
    static_features = build_static_and_cloud_features()
    osm_features = harvest_from_geofabrik_pbf()
    all_raw = static_features + osm_features

    deduped: Dict[str, Dict[str, Any]] = {}
    for feat in all_raw:
        fid = str(feat.get("properties", {}).get("id", len(deduped)))
        deduped[fid] = feat

    sorted_features = sorted(deduped.values(), key=z_order_sort_key)
    if not sorted_features:
        logging.error("Zero features generated; aborting.")
        sys.exit(1)

    prev_count = existing_feature_count(OUTPUT_FILE)
    if len(osm_features) == 0 and prev_count > len(sorted_features):
        logging.warning(
            "PBF harvest returned 0 features and %s already has %d features; preserving existing dataset.",
            OUTPUT_FILE,
            prev_count,
        )
        return

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump({"type": "FeatureCollection", "features": sorted_features}, f, separators=(",", ":"))

    logging.info(
        "Wrote %d total features (%d OSM + %d static) to %s (%.1f KB)",
        len(sorted_features),
        len(osm_features),
        len(static_features),
        OUTPUT_FILE,
        OUTPUT_FILE.stat().st_size / 1024,
    )


if __name__ == "__main__":
    main()
