"""
pipelines/build_wales_resilience_layer.py
Live-capable, offline-safe spatial ETL for Datum Zero (Wales).
Attempts live Overpass tiled queries first, falls back to Geofabrik Wales PBF
via osmium with HTTP Range resume on dropped connections, and preserves
existing cached GeoJSON if external sources are unavailable.
"""

import json
import logging
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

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
GEOFABRIK_WALES_PBF_URL = "https://download.geofabrik.de/europe/united-kingdom/wales-latest.osm.pbf"
OUTPUT_FILE = Path("dist/wales_resilience_master.geojson")

OVERPASS_MIRRORS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
    "https://lz4.overpass-api.de/api/interpreter",
]

WALES_QUERY_TILES: List[Tuple[str, Tuple[float, float, float, float]]] = [
    ("North-Wales", (-4.90, 52.80, -2.85, 53.45)),
    ("Mid-Wales", (-4.45, 52.10, -2.90, 52.82)),
    ("South-Wales", (-5.40, 51.35, -2.65, 52.10)),
]

MINOR_PATH_TYPES = {"footway", "path", "track", "bridleway", "cycleway", "steps"}

VERIFIED_WELSH_REPEATERS: List[Dict[str, Any]] = [
    {
        "id": "COM_GB3AR",
        "name": "GB3AR - Bangor Mountain Radio Repeater",
        "coords": [-4.1262, 53.2214],
        "plainSummary": "Backup emergency two-way radio relay with battery power when mobile networks fail.",
        "metric": "TX: 145.725 MHz | RX: 145.125 MHz | Offset: -0.6 MHz",
        "action": "2m analog voice repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3GW",
        "name": "GB3GW - Great Orme Radio Repeater",
        "coords": [-3.8550, 53.3320],
        "plainSummary": "Coastal emergency two-way radio relay covering Conwy Bay, Llandudno, and Anglesey.",
        "metric": "TX: 433.000 MHz | RX: 434.600 MHz | Offset: +1.6 MHz",
        "action": "70cm coastal analog voice repeater (+1.6 MHz shift).",
    },
    {
        "id": "COM_GB3MW",
        "name": "GB3MW - Aberystwyth / Plynlimon Radio Repeater",
        "coords": [-3.9825, 52.4142],
        "plainSummary": "Mid-Wales emergency two-way radio relay covering Cardigan Bay and Cambrian hills.",
        "metric": "TX: 145.600 MHz | RX: 145.000 MHz | Offset: -0.6 MHz",
        "action": "2m Mid-Wales repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3RD",
        "name": "GB3RD - Radnor Forest / Mid-Wales Repeater",
        "coords": [-3.1850, 52.2750],
        "plainSummary": "Inland Powys two-way radio relay covering Llandrindod Wells, Rhayader, and Wye valley.",
        "metric": "TX: 145.700 MHz | RX: 145.100 MHz | Offset: -0.6 MHz",
        "action": "2m rural Powys repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3WW",
        "name": "GB3WW - Preseli Hills Radio Repeater",
        "coords": [-4.7731, 51.9462],
        "plainSummary": "West Wales emergency two-way radio relay atop the Preseli ridge.",
        "metric": "TX: 145.625 MHz | RX: 145.025 MHz | Offset: -0.6 MHz",
        "action": "2m West Wales repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3SW",
        "name": "GB3SW - Kilvey Hill Radio Repeater (Swansea)",
        "coords": [-3.9167, 51.6247],
        "plainSummary": "Emergency two-way radio relay covering Swansea Bay and Gower.",
        "metric": "TX: 145.675 MHz | RX: 145.075 MHz | Offset: -0.6 MHz",
        "action": "2m South Wales coastal repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3MH",
        "name": "GB3MH - Mynydd Machen Radio Repeater",
        "coords": [-3.1194, 51.5942],
        "plainSummary": "Emergency two-way radio relay serving South Wales valleys.",
        "metric": "TX: 145.650 MHz | RX: 145.050 MHz | Offset: -0.6 MHz",
        "action": "2m South Wales valley repeater (-0.6 MHz shift).",
    },
]

VERIFIED_NRW_GAUGES: List[Dict[str, Any]] = [
    {
        "id": "NRW_GAUGE_GLASLYN",
        "name": "River Glaslyn Flood Gauge (Beddgelert)",
        "coords": [-4.1025, 53.0110],
        "plainSummary": "Tracks river rise from Yr Wyddfa. High levels flood the A498 Aberglaslyn corridor.",
        "metric": "Alert: 1.65m | Severe: 2.10m | Basin: Eryri South",
        "action": "Avoid low valley crossings in heavy rain; use higher A4085 diversion if flooded.",
    },
    {
        "id": "NRW_GAUGE_CONWY",
        "name": "River Conwy Flood Gauge (Llanrwst)",
        "coords": [-3.7960, 53.1385],
        "plainSummary": "Tracks fast river flooding around Llanrwst bridge and upper Conwy floodplain.",
        "metric": "Alert: 2.40m | Overtop: 3.10m | Basin: Conwy",
        "action": "Use elevated A470 routing when valley lanes flood.",
    },
    {
        "id": "NRW_GAUGE_SEVERN_LLANIDLOES",
        "name": "Upper River Severn Flood Gauge (Llanidloes)",
        "coords": [-3.5415, 52.4488],
        "plainSummary": "Monitors Pumlumon headwater surges entering the upper Severn valley.",
        "metric": "Alert: 1.80m | Severe: 2.45m | Basin: Upper Severn",
        "action": "Watch low valley crossings along A470/A483 during heavy upland rain.",
    },
    {
        "id": "NRW_GAUGE_WYE_RHAYADER",
        "name": "River Wye Flood Gauge (Rhayader)",
        "coords": [-3.5138, 52.3005],
        "plainSummary": "Monitors upland runoff from the Cambrian Mountains and Elan valley.",
        "metric": "Alert: 2.10m | Severe: 2.85m | Basin: Upper Wye",
        "action": "Check river levels before using low valley lanes.",
    },
    {
        "id": "NRW_GAUGE_TEIFI_TREGARON",
        "name": "River Teifi Flood Gauge (Tregaron)",
        "coords": [-3.9362, 52.2195],
        "plainSummary": "Tracks bog and upland runoff across Cors Caron and western Cambrian slopes.",
        "metric": "Alert: 1.90m | Severe: 2.50m | Basin: Teifi",
        "action": "Low-lying B4343 valley roads flood early during prolonged rain.",
    },
    {
        "id": "NRW_GAUGE_TYWI_LLANDOVERY",
        "name": "River Tywi Flood Gauge (Llandovery)",
        "coords": [-3.7985, 51.9920],
        "plainSummary": "Tracks Tywi valley river levels downstream of Llyn Brianne.",
        "metric": "Alert: 2.30m | Severe: 3.10m | Basin: Tywi Basin",
        "action": "Avoid floodplain lanes along A4069/A40 during high-water alerts.",
    },
    {
        "id": "NRW_GAUGE_TAFF",
        "name": "River Taff Flood Gauge (Pontypridd)",
        "coords": [-3.3388, 51.6012],
        "plainSummary": "Tracks fast valley runoff at the Taff and Rhondda confluence.",
        "metric": "Alert: 2.60m | Severe: 3.50m | Taff/Rhondda",
        "action": "Watch low valley roads in heavy rain; use elevated bypasses where available.",
    },
]

VERIFIED_CELLULAR_DEAD_ZONES: List[Dict[str, Any]] = [
    {
        "id": "SIG_DEAD_OGWEN",
        "name": "Ogwen Valley — Cellular Blackout Corridor",
        "line": [[-4.0560, 53.1680], [-4.0340, 53.1440], [-4.0160, 53.1240], [-3.9880, 53.1120]],
        "buffer_m": 950.0,
        "plainSummary": "Steep glacial valley with cellular signal drop. Rely on offline maps and VHF radio.",
        "metric": "Cellular Blackout | Offline Maps + VHF Backup",
        "action": "Download offline vector maps before entering valley.",
    },
    {
        "id": "SIG_DEAD_ELAN_CAMBRIAN",
        "name": "Elan Valley & Elenydd — Cellular Blackout Corridor",
        "line": [[-3.7850, 52.3680], [-3.7200, 52.3250], [-3.6550, 52.2820], [-3.6040, 52.2480], [-3.5680, 52.2200]],
        "buffer_m": 2200.0,
        "plainSummary": "Remote Mid-Wales upland plateau with minimal or zero mobile signal.",
        "metric": "Mid-Wales Upland Blackout | Offline Routing",
        "action": "Use cached offline maps, compass/bearing checks, and spare power.",
    },
    {
        "id": "SIG_DEAD_ABERGWESYN_TYWI",
        "name": "Abergwesyn Pass & Upper Tywi — Cellular Blackout",
        "line": [[-3.7650, 52.1650], [-3.7150, 52.1420], [-3.6620, 52.1260], [-3.6100, 52.1150]],
        "buffer_m": 1600.0,
        "plainSummary": "Remote mountain pass and valley corridor with prolonged cellular loss.",
        "metric": "Remote Pass Blackout | Weather & Road Pinch",
        "action": "Verify pass conditions and carry offline maps before crossing.",
    },
]

VERIFIED_MOUNTAIN_CRAG_CLOUDS: List[Dict[str, Any]] = [
    {
        "id": "CRAG_CRIB_GOCH",
        "name": "Crib Goch & High Ridge Exposure Zone",
        "line": [[-4.0635, 53.0768], [-4.0725, 53.0752], [-4.0785, 53.0738], [-4.0763, 53.0685]],
        "buffer_m": 240.0,
        "plainSummary": "Exposed narrow ridge with steep drops and severe wind/ice hazard.",
        "metric": "High Exposure Ridge | Wind & Ice Hazard",
        "action": "Avoid exposed scrambling ridges in high winds, low cloud, or ice.",
    },
    {
        "id": "CRAG_BANNAU",
        "name": "Pen y Fan & Central Beacons Ridge Exposure",
        "line": [[-3.4520, 51.8835], [-3.4375, 51.8825], [-3.4210, 51.8810]],
        "buffer_m": 320.0,
        "plainSummary": "Exposed upland ridge subject to rapid weather shifts, low cloud, and steep drops.",
        "metric": "Highland Ridge | Weather & Navigation Risk",
        "action": "Carry navigation gear and storm layers; descend early in deteriorating weather.",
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
                "plainSummary": "Natural groundwater spring. Filter or boil for 60s before drinking.",
                "categoryLabel": "OSM HYDROLOGY / NATURAL SPRING",
                "accentColor": "#00E5FF",
                "threatWeight": 0.0,
                "primaryMetric": "Gravity Spring Discharge | Boil 60s",
                "operationalAction": "Filter with 0.1-micron filter or boil at a rolling boil for 60s.",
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
                "plainSummary": "Water supply point. Filter or boil if supply or pressure is affected.",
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
                "operationalAction": "Use for emergency storm shelter; carry insulation and water filter.",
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
                "plainSummary": "Hospital or community medical clinic. Call 999 or NHS 111 for urgent guidance.",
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
                "plainSummary": "Community emergency heart defibrillator. Call 999 for cabinet keypad access.",
                "categoryLabel": "PUBLIC ACCESS DEFIBRILLATOR",
                "accentColor": "#10B981",
                "threatWeight": 0.0,
                "primaryMetric": "Public Access AED",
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
                "plainSummary": "Telecommunications mast. Signal/power may drop during prolonged outages.",
                "categoryLabel": "COMMUNICATIONS TOWER / MAST",
                "accentColor": "#FFB800",
                "threatWeight": 0.0,
                "primaryMetric": "Telecom / Broadcast Mast",
                "operationalAction": "Expect signal drop during extended grid failures.",
            },
        }
    if tags.get("amenity") == "fire_station" or tags.get("emergency") in ("lifeboat_station", "mountain_rescue"):
        if tags.get("emergency") == "lifeboat_station":
            badge, default_name = "RNLI LIFEBOAT STATION", "RNLI Coastal Lifeboat Station"
        elif tags.get("emergency") == "mountain_rescue":
            badge, default_name = "MOUNTAIN RESCUE BASE", "Mountain Rescue Team Base"
        else:
            badge, default_name = "FIRE & RESCUE STATION", "Fire & Rescue Station"
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"BASELINE_{raw_id}",
                "name": tags.get("name", default_name),
                "category": "baseline",
                "plainBadge": badge,
                "plainSummary": "Emergency response reference station. Call 999 in emergencies.",
                "categoryLabel": "STATUTORY EMERGENCY HUB",
                "accentColor": "#94A3B8",
                "threatWeight": 0.0,
                "primaryMetric": "Statutory Emergency Response Hub",
                "operationalAction": "Call 999 in emergencies.",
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
                "plainSummary": "Road crosses river water. Impassable after heavy upland rain.",
                "categoryLabel": "VEHICULAR RIVER FORD",
                "accentColor": "#FFB800",
                "threatWeight": 10.0,
                "primaryMetric": "Unmonitored Ford Crossing",
                "operationalAction": "Check depth and flow before crossing; divert during rain.",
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
                "plainSummary": "High-elevation road pass exposed to wind, ice, and snowdrifts.",
                "categoryLabel": "HIGHLAND ROAD PINCH POINT",
                "accentColor": "#FFB800",
                "threatWeight": 4.0,
                "primaryMetric": f"Elevation Pinch Point{ele_note}",
                "operationalAction": "Check weather and road status before crossing.",
            },
        }
    return None


def harvest_live_overpass() -> List[Dict[str, Any]]:
    headers = {"User-Agent": "DatumZero-ETL/3.1 (https://github.com/LeonOsiris/datum-zero-data)"}
    features: List[Dict[str, Any]] = []
    seen = set()

    for idx, (tile_name, (min_lon, min_lat, max_lon, max_lat)) in enumerate(WALES_QUERY_TILES):
        bbox_str = f"{min_lat},{min_lon},{max_lat},{max_lon}"
        query = f"""
        [out:json][timeout:15];
        (
          node["natural"="spring"]({bbox_str});
          node["amenity"~"^(drinking_water|shelter|hospital|clinic|fire_station)$"]({bbox_str});
          node["man_made"~"^(water_well|water_tower|reservoir_covered|mast)$"]({bbox_str});
          node["tourism"~"^(wilderness_hut|alpine_hut)$"]({bbox_str});
          node["emergency"~"^(defibrillator|lifeboat_station|mountain_rescue)$"]({bbox_str});
          node["ford"="yes"]["highway"]({bbox_str});
          node["mountain_pass"="yes"]({bbox_str});
        );
        out body;
        """
        tile_data = None
        for m_i in range(len(OVERPASS_MIRRORS)):
            url = OVERPASS_MIRRORS[(idx + m_i) % len(OVERPASS_MIRRORS)]
            try:
                logging.info("Live Overpass [%s] via %s...", tile_name, url)
                resp = requests.post(url, data={"data": query}, headers=headers, timeout=(4, 15))
                if resp.ok:
                    tile_data = resp.json()
                    break
            except Exception as exc:
                logging.warning("Overpass %s failed on %s (%s)", tile_name, url, exc)

        if not tile_data:
            continue

        for el in tile_data.get("elements", []):
            if el.get("type") != "node" or not el.get("id"):
                continue
            raw_id = f"node_{el['id']}"
            if raw_id in seen or el.get("lat") is None or el.get("lon") is None:
                continue
            feat = build_point_feature(raw_id, float(el["lon"]), float(el["lat"]), el.get("tags", {}))
            if feat:
                seen.add(raw_id)
                features.append(feat)

        time.sleep(0.5)

    logging.info("Live Overpass harvested %d OSM features.", len(features))
    return features


class WalesPbfHandler(osmium.SimpleHandler):
    def __init__(self) -> None:
        super().__init__()
        self.features: List[Dict[str, Any]] = []
        self.seen = set()

    def node(self, n: osmium.osm.Node) -> None:
        if not n.location.valid():
            return
        lon, lat = float(n.location.lon), float(n.location.lat)
        if not (WALES_BBOX[0] <= lon <= WALES_BBOX[2] and WALES_BBOX[1] <= lat <= WALES_BBOX[3]):
            return
        raw_id = f"node_{n.id}"
        if raw_id in self.seen:
            return
        feat = build_point_feature(raw_id, lon, lat, {k: v for k, v in n.tags})
        if feat:
            self.seen.add(raw_id)
            self.features.append(feat)


def download_pbf_with_resume(dest_path: Path, max_attempts: int = 8) -> bool:
    """Download Geofabrik Wales PBF using HTTP Range resume when streams drop mid-transfer."""
    base_headers = {"User-Agent": "DatumZero-ETL/3.1 (https://github.com/LeonOsiris/datum-zero-data)"}
    total_size: Optional[int] = None

    for attempt in range(1, max_attempts + 1):
        current_bytes = dest_path.stat().st_size if dest_path.exists() else 0
        headers = dict(base_headers)
        if current_bytes > 0:
            headers["Range"] = f"bytes={current_bytes}-"
            logging.info(
                "Resuming Wales PBF download from %.1f MB (attempt %d/%d)...",
                current_bytes / (1024 * 1024),
                attempt,
                max_attempts,
            )
        else:
            logging.info("Downloading Geofabrik Wales PBF from %s...", GEOFABRIK_WALES_PBF_URL)

        try:
            with requests.get(GEOFABRIK_WALES_PBF_URL, headers=headers, stream=True, timeout=(15, 60)) as resp:
                if resp.status_code == 416 and current_bytes > 0:
                    return True
                resp.raise_for_status()

                if total_size is None:
                    content_range = resp.headers.get("Content-Range", "")
                    if "/" in content_range:
                        try:
                            total_size = int(content_range.split("/")[-1])
                        except ValueError:
                            total_size = None
                    elif resp.headers.get("Content-Length"):
                        try:
                            total_size = current_bytes + int(resp.headers["Content-Length"])
                        except ValueError:
                            total_size = None

                mode = "ab" if (current_bytes > 0 and resp.status_code == 206) else "wb"
                if mode == "wb":
                    current_bytes = 0

                last_logged_mb = current_bytes // (25 * 1024 * 1024)
                with open(dest_path, mode) as f:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
                            current_bytes += len(chunk)
                            cur_mb = current_bytes // (25 * 1024 * 1024)
                            if cur_mb > last_logged_mb:
                                last_logged_mb = cur_mb
                                if total_size:
                                    logging.info(
                                        "Downloaded %.1f / %.1f MB...",
                                        current_bytes / (1024 * 1024),
                                        total_size / (1024 * 1024),
                                    )
                                else:
                                    logging.info("Downloaded %.1f MB...", current_bytes / (1024 * 1024))

                if total_size is None or current_bytes >= total_size:
                    logging.info("Completed Wales PBF download (%.1f MB).", current_bytes / (1024 * 1024))
                    return True

        except Exception as exc:
            logging.warning("PBF download attempt %d/%d interrupted (%s).", attempt, max_attempts, exc)
            time.sleep(min(5 * attempt, 20))

    logging.warning("PBF download did not finish after %d attempts.", max_attempts)
    return False


def harvest_live_pbf() -> List[Dict[str, Any]]:
    with tempfile.TemporaryDirectory() as tmpdir:
        pbf_path = Path(tmpdir) / "wales-latest.osm.pbf"
        if not download_pbf_with_resume(pbf_path):
            return []
        try:
            handler = WalesPbfHandler()
            logging.info("Parsing Wales PBF nodes with osmium...")
            handler.apply_file(str(pbf_path), locations=False)
            logging.info("Geofabrik PBF harvested %d OSM features.", len(handler.features))
            return handler.features
        except Exception as exc:
            logging.warning("PBF parse skipped (%s).", exc)
            return []


def build_baseline_features() -> List[Dict[str, Any]]:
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
    baseline = build_baseline_features()
    live_osm = harvest_live_overpass()
    if not live_osm:
        live_osm = harvest_live_pbf()

    all_features = baseline + live_osm
    deduped: Dict[str, Dict[str, Any]] = {}
    for feat in all_features:
        fid = str(feat.get("properties", {}).get("id", len(deduped)))
        deduped[fid] = feat

    sorted_features = sorted(deduped.values(), key=z_order_sort_key)
    if not sorted_features:
        logging.error("Zero features produced; aborting.")
        sys.exit(1)

    prev_count = existing_feature_count(OUTPUT_FILE)
    if len(live_osm) == 0 and prev_count > len(sorted_features):
        logging.warning(
            "Live sources unavailable and %s already has %d features; keeping existing dataset.",
            OUTPUT_FILE,
            prev_count,
        )
        return

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump({"type": "FeatureCollection", "features": sorted_features}, f, separators=(",", ":"))

    logging.info(
        "Wrote %d total features (%d live OSM + %d baseline) to %s (%.1f KB)",
        len(sorted_features),
        len(live_osm),
        len(baseline),
        OUTPUT_FILE,
        OUTPUT_FILE.stat().st_size / 1024,
    )


if __name__ == "__main__":
    main()
