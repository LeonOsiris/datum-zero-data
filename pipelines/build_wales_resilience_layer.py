"""
pipelines/build_wales_resilience_layer.py
Deterministic zero-token spatial ETL for Datum Zero (Wales).
- Uses an accurate, concave-coastline Wales land mask (tracing Caernarfon Bay,
  Cardigan Bay, Carmarthen Bay, Swansea Bay, Menai Strait, and Severn Estuary)
  plus explicit sea-exclusion zones and purges legacy synthetic cluster points
  (`RURAL_*` / `*_NW_LLYN_ANGLESEY_*`) so zero terrestrial points ever appear in the sea.
- Populates verified on-land Welsh resilience points and harvests live OSM features
  via Overpass / Geofabrik PBF with automatic existing-dataset preservation.
- Includes verified offshore installations, offshore wind arrays, and Trinity House /
  UKHO sea buoys in Welsh & adjacent waters (framed strictly around civil protection
  and maritime safety per the National Security Act 2023).
"""

import json
import logging
import math
import random
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import geopandas as gpd
import osmium
import requests
from shapely.geometry import LineString, Point, Polygon, box, mapping
from shapely.ops import unary_union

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
    ("North-West-Wales", (-4.85, 52.80, -3.70, 53.45)),
    ("North-East-Wales", (-3.70, 52.80, -2.85, 53.40)),
    ("Central-West-Coast-Ceredigion", (-4.35, 52.10, -3.75, 52.80)),
    ("Central-Uplands-Powys-North", (-3.75, 52.35, -2.95, 52.80)),
    ("Central-Uplands-Powys-South", (-3.75, 51.95, -2.95, 52.35)),
    ("Mid-West-Teifi-Preseli", (-4.85, 51.85, -3.85, 52.25)),
    ("South-West-Wales", (-5.35, 51.55, -4.05, 51.95)),
    ("South-East-Wales", (-4.05, 51.38, -2.68, 51.95)),
]

MINOR_PATH_TYPES = {"footway", "path", "track", "bridleway", "cycleway", "steps"}

# Terrestrial/on-land badges that must strictly sit on Welsh land
LAND_ONLY_BADGES = {
    "PHARMACY",
    "NATURAL WATER SPRING",
    "DRINKING WATER TAP / WELL",
    "WATER RESERVOIR / TOWER",
    "FLOODING RIVER CROSSING",
    "EXPOSED MOUNTAIN PASS",
    "DEFIBRILLATOR (AED)",
    "DEFIBRILLATOR & BLEED KIT",
    "EMERGENCY WEATHER SHELTER",
    "HOSPITAL / A&E",
    "MEDICAL CLINIC",
    "FIRE & RESCUE STATION",
    "MOUNTAIN RESCUE BASE",
    "RIVER FLOOD GAUGE",
    "TELECOM & RADIO MAST",
    "MAJOR TELECOM TOWER",
    "PUBLIC CCTV CAMERA",
    "PUBLIC TRAFFIC CAMERA",
    "PETROL STATION",
    "RAIL STATION",
    "MOUNTAIN PEAK",
    "POWER STATION",
    "NUCLEAR FACILITY",
    "CHEMICAL FACILITY",
}

# High-resolution Welsh coastline & Anglesey polygons tracing concave bays
# (Swansea Bay, Carmarthen Bay, Cardigan Bay, Aberaeron coast, Tremadog Bay,
# Pwllheli bay, and Caernarfon Bay) so coastal water sits strictly outside land.
WALES_LAND_POLYGONS: List[Polygon] = [
    # 1. Ynys Mon (Anglesey) & Holy Island
    Polygon([
        (-4.68, 53.30), (-4.58, 53.40), (-4.45, 53.42), (-4.28, 53.41),
        (-4.12, 53.31), (-4.16, 53.23), (-4.26, 53.18), (-4.39, 53.14),
        (-4.50, 53.18), (-4.61, 53.22), (-4.68, 53.27), (-4.68, 53.30),
    ]),
    # 2. Llŷn Peninsula (narrow west-southwest peninsula; keeps Tremadog Bay & Caernarfon Bay outside)
    Polygon([
        (-4.76, 52.81), (-4.70, 52.88), (-4.58, 52.94), (-4.42, 53.00),
        (-4.26, 53.03), (-4.22, 52.97), (-4.35, 52.91), (-4.44, 52.89),
        (-4.52, 52.83), (-4.62, 52.79), (-4.76, 52.81),
    ]),
    # 3. North Wales Mainland (Caernarfon, Eryri, Conwy, Denbighshire, Flintshire, Wrexham)
    Polygon([
        (-4.28, 53.14), (-4.14, 53.22), (-3.96, 53.27), (-3.82, 53.32),
        (-3.55, 53.32), (-3.32, 53.34), (-3.12, 53.33), (-2.98, 53.20),
        (-2.95, 53.02), (-2.98, 52.84), (-3.45, 52.79), (-3.92, 52.77),
        (-4.11, 52.80), (-4.11, 52.92), (-4.22, 53.01), (-4.28, 53.14),
    ]),
    # 4. Mid & West Wales (Meirionnydd, Ceredigion, Powys — keeping Cardigan Bay & Aberaeron sea outside)
    Polygon([
        (-4.11, 52.80), (-3.92, 52.77), (-3.45, 52.79), (-2.98, 52.84),
        (-3.02, 52.35), (-3.12, 51.95), (-3.85, 51.95), (-4.35, 52.04),
        (-4.65, 52.10), (-4.44, 52.15), (-4.32, 52.21), (-4.27, 52.245),
        (-4.15, 52.33), (-4.09, 52.42), (-4.06, 52.54), (-4.10, 52.70),
        (-4.11, 52.80),
    ]),
    # 5. South-West Wales (Pembrokeshire & Carmarthenshire — concave Carmarthen Bay)
    Polygon([
        (-5.32, 51.88), (-5.05, 52.01), (-4.65, 52.09), (-4.15, 52.04),
        (-3.88, 51.95), (-3.90, 51.74), (-4.12, 51.76), (-4.34, 51.77),
        (-4.48, 51.75), (-4.70, 51.67), (-4.96, 51.62), (-5.18, 51.69),
        (-5.27, 51.78), (-5.32, 51.88),
    ]),
    # 6. South & South-East Wales (Gower, Swansea — excluding Swansea Bay — Valleys, Cardiff, Newport, Gwent)
    Polygon([
        (-4.30, 51.60), (-4.15, 51.64), (-3.98, 51.62), (-3.94, 51.61),
        (-3.88, 51.95), (-3.12, 51.95), (-2.68, 51.85), (-2.70, 51.58),
        (-2.98, 51.53), (-3.16, 51.40), (-3.45, 51.39), (-3.72, 51.47),
        (-3.84, 51.58), (-3.94, 51.61), (-4.02, 51.57), (-4.26, 51.56),
        (-4.30, 51.60),
    ]),
]

WALES_LAND_UNION = unary_union(WALES_LAND_POLYGONS)

# Explicit sea exclusions covering Caernarfon Bay, Tremadog/Pwllheli Bay,
# Cardigan Bay off Aberaeron, Swansea Bay, and the Bristol Channel.
OFFSHORE_WATER_EXCLUSIONS: List[Polygon] = [
    box(-5.50, 52.98, -4.35, 53.17),   # Caernarfon Bay & Western Irish Sea
    box(-4.62, 52.80, -4.40, 52.878),  # Pwllheli / Llanbedrog coastal bay
    box(-4.52, 52.83, -4.22, 52.97),   # Tremadog Bay
    box(-5.50, 52.23, -4.285, 52.80),  # Cardigan Bay off Aberaeron & Aberystwyth
    box(-5.50, 52.16, -4.45, 52.24),   # Outer Cardigan Bay off New Quay
    box(-3.935, 51.56, -3.84, 51.615), # Swansea Bay
    box(-4.65, 51.30, -3.96, 51.55),   # Outer Carmarthen Bay / Bristol Channel West
    box(-3.82, 51.30, -2.95, 51.38),   # Central Bristol Channel
]

OFFSHORE_WATER_UNION = unary_union(OFFSHORE_WATER_EXCLUSIONS)

# Legitimate offshore installations & major sea/navigation buoys in Welsh & adjacent seas
VERIFIED_OFFSHORE_SEA_NODES: List[Dict[str, Any]] = [
    {
        "id": "SEA_INST_DOUGLAS_CCS",
        "name": "Liverpool Bay — Douglas Offshore Installation (HyNet)",
        "coords": [-3.5450, 53.4920],
        "category": "grid_down",
        "plainBadge": "POWER GRID NODE",
        "plainSummary": "Offshore platform installation in Liverpool Bay; civil protection & maritime safety buffer.",
        "categoryLabel": "OFFSHORE ENERGY & CCS INSTALLATION",
        "accentColor": "#FF3B30",
        "threatWeight": 3.5,
        "primaryMetric": "Liverpool Bay Offshore Hub | 500m Maritime Safety Zone",
        "operationalAction": "Observe statutory offshore exclusion/safety zones and check UKHO/MCA notices.",
    },
    {
        "id": "SEA_INST_HAMILTON_LENNOX",
        "name": "Liverpool Bay — Hamilton & Lennox Offshore Platforms",
        "coords": [-3.4680, 53.4780],
        "category": "grid_down",
        "plainBadge": "POWER GRID NODE",
        "plainSummary": "Offshore energy & storage platforms in Liverpool Bay; maritime clearance & safety awareness.",
        "categoryLabel": "OFFSHORE ENERGY & CCS INSTALLATION",
        "accentColor": "#FF3B30",
        "threatWeight": 3.5,
        "primaryMetric": "Liverpool Bay Platforms | Subsea Pipeline Corridor",
        "operationalAction": "Keep clear of offshore platforms and subsea pipeline anchor/trawl restrictions.",
    },
    {
        "id": "SEA_WIND_GWYNT_Y_MOR",
        "name": "Gwynt y Môr Offshore Wind Array Hub (North Wales)",
        "coords": [-3.6150, 53.4520],
        "category": "grid_down",
        "plainBadge": "POWER STATION",
        "plainSummary": "Offshore wind generation array off the North Wales coast; civil protection & marine awareness.",
        "categoryLabel": "OFFSHORE WIND GENERATION | NORTH WALES",
        "accentColor": "#FFB800",
        "threatWeight": 2.0,
        "primaryMetric": "Offshore Wind Array | Irish Sea Sector",
        "operationalAction": "Check Admiralty charts and turbine/substation safety guidance before marine transit.",
    },
    {
        "id": "SEA_WIND_RHYL_FLATS",
        "name": "Rhyl Flats Offshore Wind Array (Conwy / Denbigh Coast)",
        "coords": [-3.6520, 53.3880],
        "category": "grid_down",
        "plainBadge": "POWER GRID NODE",
        "plainSummary": "Coastal offshore wind array north of Llandudno/Colwyn Bay; marine & weather reference.",
        "categoryLabel": "OFFSHORE WIND GENERATION | CONWY BAY",
        "accentColor": "#FFB800",
        "threatWeight": 1.8,
        "primaryMetric": "Rhyl Flats Array | Conwy Bay",
        "operationalAction": "Monitor sea state, wind, and coastal navigation notices.",
    },
    {
        "id": "SEA_BUOY_MENAI_APPROACH",
        "name": "Caernarfon Bay / Menai Strait Offshore Buoy",
        "coords": [-4.4850, 53.0650],
        "category": "baseline",
        "plainBadge": "MARITIME / COASTAL HUB",
        "plainSummary": "Offshore navigation & tidal approach reference point in Caernarfon Bay.",
        "categoryLabel": "SEA NAVIGATION BUOY | CAERNARFON BAY",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Offshore Approach Buoy | Swell & Tide Reference",
        "operationalAction": "Check tide tables and swell before entering coastal waters or Llyn/Menai approaches.",
    },
    {
        "id": "SEA_BUOY_ANGLESEY_NORTH_WEST",
        "name": "South Stack / Holyhead Western Sea Buoy",
        "coords": [-4.8650, 53.3050],
        "category": "baseline",
        "plainBadge": "MARITIME / COASTAL HUB",
        "plainSummary": "Western Irish Sea / Holyhead approach navigation & tidal stream reference point.",
        "categoryLabel": "SEA NAVIGATION BUOY | HOLYHEAD APPROACH",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Irish Sea Approach | Strong Tidal Streams",
        "operationalAction": "Verify tide streams, wind over tide, and harbour notices in exposed waters.",
    },
    {
        "id": "SEA_BUOY_CARDIGAN_BAY",
        "name": "Cardigan Bay Offshore Met / Navigation Buoy",
        "coords": [-4.4250, 52.3850],
        "category": "baseline",
        "plainBadge": "MARITIME / COASTAL HUB",
        "plainSummary": "Open Cardigan Bay marine & wave/weather reference buoy offshore of Ceredigion.",
        "categoryLabel": "SEA NAVIGATION BUOY | CARDIGAN BAY",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Cardigan Bay Offshore | Sea State & Swell",
        "operationalAction": "Check marine forecast and range/coastal notices before offshore movement.",
    },
    {
        "id": "SEA_BUOY_ST_GOWAN_LIGHT",
        "name": "St Gowan Shoals Lighted Buoy (South Pembrokeshire)",
        "coords": [-4.9520, 51.5350],
        "category": "hazards",
        "plainBadge": "SEA HAZARD",
        "plainSummary": "Offshore lighted navigation buoy marking shoals and overfalls south of St Govan's Head.",
        "categoryLabel": "SEA NAVIGATION & TIDAL HAZARD | PEMBROKESHIRE",
        "accentColor": "#FF3B30",
        "threatWeight": 6.2,
        "primaryMetric": "Offshore Shoals & Overfalls Buoy",
        "operationalAction": "Check tide tables, swell, and range notices before transiting offshore waters.",
    },
    {
        "id": "SEA_BUOY_ENGLISH_WELSH_GROUNDS",
        "name": "English & Welsh Grounds Lighted Buoy (Bristol Channel)",
        "coords": [-2.9990, 51.4521],
        "category": "hazards",
        "plainBadge": "SEA HAZARD",
        "plainSummary": "Bristol Channel lighted navigation buoy marking shoals and strong tidal streams.",
        "categoryLabel": "SEA NAVIGATION & TIDAL HAZARD | BRISTOL CHANNEL",
        "accentColor": "#FF3B30",
        "threatWeight": 6.5,
        "primaryMetric": "Bristol Channel Shoal / Stream Buoy",
        "operationalAction": "Check Admiralty tide/stream data and weather before transiting the channel.",
    },
]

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

VERIFIED_RURAL_AND_INFRA_NODES: List[Dict[str, Any]] = [
    {
        "id": "BASELINE_LLYN_PWLLHELI_HARBOUR",
        "name": "Pwllheli Harbour, Marina & RNLI Lifeboat Hub",
        "coords": [-4.4045, 52.8865],
        "category": "baseline",
        "plainBadge": "MARITIME / COASTAL HUB",
        "plainSummary": "Primary Llyn Peninsula harbour, coastal shelter, and RNLI lifeboat station.",
        "categoryLabel": "MARITIME & COASTAL INFRASTRUCTURE | PWLLHELI",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Llyn Peninsula Maritime & SAR Hub",
        "operationalAction": "Check tide times and Cardigan Bay swell before coastal transit; dial 999 for Coastguard.",
    },
    {
        "id": "MEDICAL_LLYN_YSBYTY_BRYN_BERYL",
        "name": "Ysbyty Bryn Beryl Community Hospital (Pwllheli)",
        "coords": [-4.4215, 52.8935],
        "category": "medical",
        "plainBadge": "MEDICAL CLINIC",
        "plainSummary": "Llyn Peninsula community hospital and healthcare hub in Pwllheli.",
        "categoryLabel": "NHS WALES COMMUNITY HOSPITAL | PWLLHELI",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "Llyn Peninsula Healthcare Hub | A497",
        "operationalAction": "Verify local service hours or call NHS 111 / 999 for urgent care.",
    },
    {
        "id": "BASELINE_CEREDIGION_ABERAERON_HARBOUR",
        "name": "Aberaeron Harbour & Coastal Watch Hub",
        "coords": [-4.2615, 52.2435],
        "category": "baseline",
        "plainBadge": "MARITIME / COASTAL HUB",
        "plainSummary": "Central Cardigan Bay coastal harbour and River Aeron estuary reference point.",
        "categoryLabel": "MARITIME & COASTAL INFRASTRUCTURE | ABERAERON",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Cardigan Bay Coastal Hub | A487 Corridor",
        "operationalAction": "Monitor tide stage, coastal swell, and River Aeron runoff during storms.",
    },
    {
        "id": "HAZARDS_CEREDIGION_AERON_GAUGE",
        "name": "River Aeron & Coastal Flood Watch (Aberaeron)",
        "coords": [-4.2565, 52.2415],
        "category": "hazards",
        "plainBadge": "RIVER FLOOD GAUGE",
        "plainSummary": "Tracks River Aeron discharge and high-tide surge risk at Aberaeron harbour.",
        "categoryLabel": "NRW RIVER & COASTAL TELEMETRY | ABERAERON",
        "accentColor": "#FF3B30",
        "threatWeight": 5.0,
        "primaryMetric": "Aeron Catchment & Harbour Surge Monitor",
        "operationalAction": "Avoid low harbourside roads during spring tides combined with heavy upland rain.",
    },
    {
        "id": "BASELINE_RURAL_ABERGWESYN_PASS",
        "name": "Abergwesyn Mountain Pass / Devil's Staircase",
        "coords": [-3.7195, 52.1425],
        "category": "hazards",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "plainSummary": "Steep single-track upland pass linking Ceredigion and Powys; severe weather and gradient hazard.",
        "categoryLabel": "RURAL MOUNTAIN PASS | CENTRAL WALES",
        "accentColor": "#FFB800",
        "threatWeight": 5.5,
        "primaryMetric": "Single-Track Upland Pass | Snow, Ice & Steep Gradient",
        "operationalAction": "Check weather and road conditions before crossing; avoid in ice or heavy rain.",
    },
    {
        "id": "BASELINE_RURAL_BWLCH_Y_GROES",
        "name": "Bwlch y Groes High Mountain Pass (Eryri South)",
        "coords": [-3.6790, 52.7855],
        "category": "hazards",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "plainSummary": "High-elevation remote pass (~545m) between Lake Vyrnwy and Dinas Mawddwy.",
        "categoryLabel": "RURAL MOUNTAIN PASS | POWYS / GWYNEDD",
        "accentColor": "#FFB800",
        "threatWeight": 5.0,
        "primaryMetric": "High Pass (~545m) | Remote Exposure",
        "operationalAction": "Carry offline maps, warm layers, and emergency kit in winter/storm conditions.",
    },
    {
        "id": "BASELINE_RURAL_GOSPEL_PASS",
        "name": "Gospel Pass (Bwlch yr Efengyl — Black Mountains)",
        "coords": [-3.1280, 51.9610],
        "category": "hazards",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "plainSummary": "High upland pass (~549m) on the Black Mountains ridge between Hay-on-Wye and Llanthony.",
        "categoryLabel": "RURAL MOUNTAIN PASS | BLACK MOUNTAINS",
        "accentColor": "#FFB800",
        "threatWeight": 4.8,
        "primaryMetric": "High Pass (~549m) | Wind & Cloud Exposure",
        "operationalAction": "Verify road/weather status; narrow gradients and sudden low cloud common.",
    },
    {
        "id": "RESUPPLY_RURAL_PLUMLUMON_HEADWATERS",
        "name": "Pumlumon (Plynlimon) Severn & Wye Headwater Spring Zone",
        "coords": [-3.7240, 52.4690],
        "category": "resupply",
        "plainBadge": "NATURAL WATER SPRING",
        "plainSummary": "Upland headwater catchment feeding the River Severn and River Wye. Filter or boil 60s.",
        "categoryLabel": "HYDROLOGY / UPLAND HEADWATERS | MID-WALES",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Cambrian Headwaters | Filter (0.1um) or Boil 60s",
        "operationalAction": "Filter and boil for 60s before drinking; avoid bog/livestock seepage.",
    },
    {
        "id": "RESUPPLY_RURAL_RADNOR_FOREST_SPRING",
        "name": "Radnor Forest Upland Water Source (New Radnor)",
        "coords": [-3.1920, 52.2790],
        "category": "resupply",
        "plainBadge": "NATURAL WATER SPRING",
        "plainSummary": "Rural upland water reference in Radnor Forest. Filter or boil before drinking.",
        "categoryLabel": "HYDROLOGY / RURAL WATER | RADNOR",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upland Spring Reference | Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil at a rolling boil for 60s.",
    },
    {
        "id": "RESUPPLY_RURAL_VYRNWY_CATCHMENT",
        "name": "Lake Vyrnwy & Upper Vyrnwy Water Catchment",
        "coords": [-3.5160, 52.7620],
        "category": "resupply",
        "plainBadge": "WATER RESERVOIR / TOWER",
        "plainSummary": "Major rural reservoir and upland catchment in northern Powys.",
        "categoryLabel": "WATER INFRASTRUCTURE | VYRNWY",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upland Reservoir Catchment | Purify Before Use",
        "operationalAction": "Observe estate/reservoir safety rules; filter or boil any untreated water.",
    },
    {
        "id": "BASELINE_RURAL_TY_NANT_BOTHY",
        "name": "Ty'n y Nant Upland Bothy / Shelter (Llandrillo)",
        "coords": [-3.4180, 52.9120],
        "category": "baseline",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "plainSummary": "Remote upland shelter in the Berwyn hills. Unheated emergency weather refuge only.",
        "categoryLabel": "UPLAND SHELTER | BERWYN HILLS",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Unheated Upland Refuge | No Grid Power",
        "operationalAction": "Carry thermal sleeping gear, water filter, and offline navigation.",
    },
    {
        "id": "BASELINE_RURAL_CARREG_WASTAD",
        "name": "Carreg Wastad / Upper Tywi Shelter Point",
        "coords": [-3.7420, 52.1260],
        "category": "baseline",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "plainSummary": "Remote central Wales upland refuge point near the upper Tywi valley.",
        "categoryLabel": "UPLAND SHELTER | UPPER TYWI",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Remote Upland Refuge | Cellular Dead Zone",
        "operationalAction": "Rely on offline maps and carry self-sufficient shelter/water gear.",
    },
    {
        "id": "GRID_PWR_DINORWIG",
        "name": "Dinorwig Pumped-Storage Hydro Station (Llanberis)",
        "coords": [-4.1155, 53.1205],
        "category": "grid_down",
        "plainBadge": "POWER STATION",
        "plainSummary": "Civil protection buffer for Dinorwig hydro-storage & tailrace discharge corridor.",
        "categoryLabel": "POWER GENERATION & GRID BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 3.0,
        "primaryMetric": "Pumped-Storage Hydro | Civil Protection Buffer",
        "operationalAction": "Observe statutory perimeter boundaries and check Llyn Peris/A4086 water/access advisories.",
    },
    {
        "id": "GRID_PWR_FFESTINIOG",
        "name": "Ffestiniog Pumped-Storage Station (Tanygrisiau)",
        "coords": [-3.9275, 52.9785],
        "category": "grid_down",
        "plainBadge": "POWER STATION",
        "plainSummary": "Upland hydro-storage facility; civil protection awareness for reservoir/tailrace flow.",
        "categoryLabel": "POWER GENERATION & GRID BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 2.5,
        "primaryMetric": "Pumped-Storage Hydro | Upland Basin",
        "operationalAction": "Observe statutory site boundaries and local water/access notices.",
    },
    {
        "id": "GRID_PWR_CONNAHS_QUAY",
        "name": "Connah's Quay Power & Grid Node (Flintshire)",
        "coords": [-3.0630, 53.2190],
        "category": "grid_down",
        "plainBadge": "POWER STATION",
        "plainSummary": "Dee estuary power generation & grid connection node; civil protection buffer.",
        "categoryLabel": "POWER GENERATION & GRID BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 2.5,
        "primaryMetric": "Estuary Power & Grid Node",
        "operationalAction": "Follow statutory emergency instructions and perimeter guidance if alerted.",
    },
    {
        "id": "GRID_PWR_ABERTHAW",
        "name": "Aberthaw Coastal Grid & Energy Site (Vale of Glamorgan)",
        "coords": [-3.4040, 51.3875],
        "category": "grid_down",
        "plainBadge": "POWER GRID NODE",
        "plainSummary": "Bristol Channel coastal energy/grid site; civil protection & coastal exposure reference.",
        "categoryLabel": "POWER GENERATION & GRID BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 2.0,
        "primaryMetric": "Bristol Channel Grid Node",
        "operationalAction": "Observe statutory site boundaries and coastal sea conditions.",
    },
    {
        "id": "GRID_PWR_PEMBROKE_CCGT",
        "name": "Pembroke Power & Energy Node (Milford Haven)",
        "coords": [-4.9960, 51.6820],
        "category": "grid_down",
        "plainBadge": "POWER STATION",
        "plainSummary": "South-West Wales power & grid corridor node; civil protection buffer.",
        "categoryLabel": "POWER GENERATION & GRID BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 2.5,
        "primaryMetric": "Milford Haven Power & Grid Node",
        "operationalAction": "Follow statutory emergency guidance and perimeter rules.",
    },
    {
        "id": "HAZ_NUC_TRAWSFYNYDD",
        "name": "Trawsfynydd Nuclear Decommissioning Site Buffer",
        "coords": [-3.9430, 52.9235],
        "category": "hazards",
        "plainBadge": "NUCLEAR FACILITY",
        "plainSummary": "Statutory civil protection awareness buffer for Trawsfynydd site & reservoir perimeter.",
        "categoryLabel": "NUCLEAR CIVIL PROTECTION BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 4.0,
        "primaryMetric": "Nuclear Site | Civil Protection Buffer",
        "operationalAction": "Observe statutory site boundaries and follow official civil protection guidance.",
    },
    {
        "id": "HAZ_NUC_WYLFA",
        "name": "Wylfa Coastal Nuclear Site Buffer (Anglesey)",
        "coords": [-4.4840, 53.4160],
        "category": "hazards",
        "plainBadge": "NUCLEAR FACILITY",
        "plainSummary": "North Anglesey coastal nuclear site; civil protection & coastal weather awareness buffer.",
        "categoryLabel": "NUCLEAR CIVIL PROTECTION BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 4.0,
        "primaryMetric": "North Anglesey Site | Civil Protection Buffer",
        "operationalAction": "Observe statutory boundaries and official emergency advisories.",
    },
    {
        "id": "HAZ_CHEM_MILFORD_HAVEN",
        "name": "Milford Haven Energy & COMAH Safety Buffer",
        "coords": [-5.0195, 51.6895],
        "category": "hazards",
        "plainBadge": "CHEMICAL FACILITY",
        "plainSummary": "HSE COMAH major-hazard industrial safety zone around Milford Haven terminals.",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 6.0,
        "primaryMetric": "HSE COMAH Consultation Zone",
        "operationalAction": "Follow statutory shelter-in-place or evacuation guidance during industrial alerts.",
    },
    {
        "id": "HAZ_CHEM_BARRY",
        "name": "Barry Docks Chemical Safety Buffer",
        "coords": [-3.2535, 51.3995],
        "category": "hazards",
        "plainBadge": "CHEMICAL FACILITY",
        "plainSummary": "HSE COMAH chemical/industrial safety buffer in Barry.",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 6.0,
        "primaryMetric": "HSE COMAH Consultation Zone",
        "operationalAction": "Follow official emergency instructions and shelter/evacuation guidance if alerted.",
    },
    {
        "id": "HAZ_CHEM_BAGLAN",
        "name": "Baglan Bay / Port Talbot Industrial Safety Buffer",
        "coords": [-3.8165, 51.6085],
        "category": "hazards",
        "plainBadge": "CHEMICAL FACILITY",
        "plainSummary": "HSE COMAH industrial safety zone along the Port Talbot / Baglan coastal corridor.",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "accentColor": "#FF3B30",
        "threatWeight": 6.0,
        "primaryMetric": "HSE COMAH Consultation Zone",
        "operationalAction": "Follow official emergency advisories and avoid restricted zones during incidents.",
    },
    {
        "id": "HAZ_SEA_TRAETH_LAFAN",
        "name": "Traeth Lafan Sands & Menai Tidal Flats Hazard",
        "coords": [-4.0520, 53.2480],
        "category": "hazards",
        "plainBadge": "FAST TIDE HAZARD",
        "plainSummary": "Wide intertidal sands and channels with rapid incoming tide and stranding risk.",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 7.5,
        "primaryMetric": "Intertidal Flats | Rapid Tide & Stranding Risk",
        "operationalAction": "Check tide tables before crossing coastal flats; stay on designated paths.",
    },
    {
        "id": "HAZ_SEA_CEFN_SIDAN",
        "name": "Cefn Sidan & Carmarthen Bay Tidal/Swash Hazard",
        "coords": [-4.3820, 51.7020],
        "category": "hazards",
        "plainBadge": "SEA HAZARD",
        "plainSummary": "Exposed sandy bay with strong rip currents, surf, and tidal channel shifts.",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 7.0,
        "primaryMetric": "Carmarthen Bay | Rip & Surf Hazard",
        "operationalAction": "Monitor sea state, swell, and tide times; heed coastal safety warnings.",
    },
    {
        "id": "HAZ_SEA_WORM_HEAD_CAUSEWAY",
        "name": "Worm's Head & Gower Tidal Causeway Hazard",
        "coords": [-4.3160, 51.5640],
        "category": "hazards",
        "plainBadge": "FAST TIDE HAZARD",
        "plainSummary": "Tidal causeway and headland subject to rapid cut-off by rising tide.",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 8.0,
        "primaryMetric": "Tidal Cut-Off Causeway | High Tide Risk",
        "operationalAction": "Verify exact tide cut-off times well in advance and never cross on a rising tide.",
    },
    {
        "id": "HAZ_SEA_PENARTH_BRISTOL_CH",
        "name": "Bristol Channel Strong Tidal Stream Zone (Lavernock)",
        "coords": [-3.1710, 51.4020],
        "category": "hazards",
        "plainBadge": "SEA HAZARD",
        "plainSummary": "High tidal range and strong stream currents in the upper Bristol Channel.",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 6.8,
        "primaryMetric": "High Tidal Range | Strong Stream Hazard",
        "operationalAction": "Check tidal stream atlases and weather before coastal or small-craft movement.",
    },
]

THREAT_CLOUD_ZONES: List[Dict[str, Any]] = [
    {
        "id": "FLOOD_CORRIDOR_CONWY",
        "name": "Conwy Valley Floodplain Corridor (Llanrwst - Betws)",
        "geom_type": "line",
        "coords": [[-3.8020, 53.1950], [-3.7960, 53.1385], [-3.7995, 53.0920]],
        "buffer_m": 650.0,
        "category": "hazards",
        "categoryLabel": "FLOOD & HYDROLOGICAL CORRIDOR",
        "plainBadge": "FLOOD CORRIDOR",
        "accentColor": "#FF3B30",
        "threatWeight": 9.0,
        "plainSummary": "NRW Flood Zone 3 valley corridor prone to rapid river inundation and road closure.",
        "metric": "NRW Flood Zone 3 | Valley Corridor 650m",
        "action": "Use elevated A470/B5106 upland bypasses during heavy rainfall.",
    },
    {
        "id": "FLOOD_CORRIDOR_GLASLYN",
        "name": "Aberglaslyn & Lower Glaslyn Flood Corridor",
        "geom_type": "line",
        "coords": [[-4.1045, 53.0180], [-4.1010, 52.9960], [-4.1290, 52.9650]],
        "buffer_m": 580.0,
        "category": "hazards",
        "categoryLabel": "NRW FLOOD ZONE 3 POLYGON",
        "plainBadge": "FLOOD ZONE 3",
        "accentColor": "#FF3B30",
        "threatWeight": 9.0,
        "plainSummary": "Rapid mountain runoff corridor from Yr Wyddfa funneling through Aberglaslyn gorge.",
        "metric": "NRW Flood Zone 3 | Gorge Runoff",
        "action": "Avoid low A498 valley floor during storm warnings; divert via A4085.",
    },
    {
        "id": "FLOOD_CORRIDOR_SEVERN_POWYS",
        "name": "Upper Severn & Newtown Floodplain Zone",
        "geom_type": "line",
        "coords": [[-3.5415, 52.4488], [-3.4380, 52.4820], [-3.3140, 52.5130]],
        "buffer_m": 720.0,
        "category": "hazards",
        "categoryLabel": "FLOOD & HYDROLOGICAL CORRIDOR",
        "plainBadge": "FLOOD CORRIDOR",
        "accentColor": "#FF3B30",
        "threatWeight": 8.5,
        "plainSummary": "Mid-Wales Severn floodplain corridor susceptible to Pumlumon headwater surges.",
        "metric": "NRW Flood Zone 3 | Upper Severn",
        "action": "Monitor NRW river levels and use elevated valley routes.",
    },
    {
        "id": "FLOOD_CORRIDOR_TAFF_RHONDDA",
        "name": "Taff & Rhondda Confluence Flood Corridor",
        "geom_type": "line",
        "coords": [[-3.4480, 51.6580], [-3.3388, 51.6012], [-3.2850, 51.5420]],
        "buffer_m": 620.0,
        "category": "hazards",
        "categoryLabel": "NRW FLOOD ZONE 3 POLYGON",
        "plainBadge": "FLOOD ZONE 3",
        "accentColor": "#FF3B30",
        "threatWeight": 9.2,
        "plainSummary": "Steep South Wales valley confluence prone to flash surface water and river overtopping.",
        "metric": "NRW Flood Zone 3 | Taff-Rhondda",
        "action": "Move to higher valley flanks during severe weather alerts.",
    },
    {
        "id": "SIG_DEAD_OGWEN",
        "name": "Ogwen Valley — Cellular Blackout Corridor",
        "geom_type": "line",
        "coords": [[-4.0560, 53.1680], [-4.0340, 53.1440], [-4.0160, 53.1240], [-3.9880, 53.1120]],
        "buffer_m": 950.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Steep glacial valley with cellular signal drop. Rely on offline maps and VHF radio.",
        "metric": "Cellular Blackout | Offline Maps + VHF Backup",
        "action": "Download offline vector maps before entering valley.",
    },
    {
        "id": "SIG_DEAD_ELAN_CAMBRIAN",
        "name": "Elan Valley & Elenydd — Cellular Blackout Corridor",
        "geom_type": "line",
        "coords": [[-3.7850, 52.3680], [-3.7200, 52.3250], [-3.6550, 52.2820], [-3.6040, 52.2480], [-3.5680, 52.2200]],
        "buffer_m": 2200.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.8,
        "plainSummary": "Remote Mid-Wales upland plateau with minimal or zero mobile signal.",
        "metric": "Mid-Wales Upland Blackout | Offline Routing",
        "action": "Use cached offline maps, compass/bearing checks, and spare power.",
    },
    {
        "id": "SIG_DEAD_ABERGWESYN_TYWI",
        "name": "Abergwesyn Pass & Upper Tywi — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.7650, 52.1650], [-3.7150, 52.1420], [-3.6620, 52.1260], [-3.6100, 52.1150]],
        "buffer_m": 1600.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Remote mountain pass and valley corridor with prolonged cellular loss.",
        "metric": "Remote Pass Blackout | Weather & Road Pinch",
        "action": "Verify pass conditions and carry offline maps before crossing.",
    },
    {
        "id": "SIG_DEAD_LLANBERIS_PASS",
        "name": "Llanberis Pass (Nant Peris - Pen-y-Pass) — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-4.0880, 53.1050], [-4.0540, 53.0920], [-4.0205, 53.0801], [-3.9920, 53.0780]],
        "buffer_m": 1100.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Deep glaciated U-shaped pass with steep rock walls blocking 4MNO cellular line-of-sight.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Offline Maps + 2m VHF",
        "action": "Cache offline vector tiles before entering pass; use GB3AR (145.725 MHz) if needed.",
    },
    {
        "id": "SIG_DEAD_ABERGLASLYN_NANTHWYNANT",
        "name": "Nantgwynant & Aberglaslyn Gorge — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-4.1045, 53.0050], [-4.0720, 53.0280], [-4.0350, 53.0520], [-4.0080, 53.0720]],
        "buffer_m": 1200.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Steep south-eastern Eryri valley corridor with severe terrain signal shadow.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Valley Dead Zone",
        "action": "Rely on offline navigation and monitor Glaslyn river gauge levels during rain.",
    },
    {
        "id": "SIG_DEAD_RHINOGYDD_COED_Y_BRENIN",
        "name": "Rhinogydd & Ganllwyd / Coed y Brenin — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.9650, 52.8750], [-3.9250, 52.8350], [-3.8950, 52.7950], [-3.8820, 52.7550]],
        "buffer_m": 1850.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Rugged Cambrian dome and forested gorges with persistent multi-network cellular loss.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Meirionnydd Interior",
        "action": "Pre-download offline map sectors and carry compass/paper backup.",
    },
    {
        "id": "SIG_DEAD_BWLCH_Y_GROES_ARAN",
        "name": "Bwlch y Groes & Aran Fawddwy — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.7250, 52.7650], [-3.6790, 52.7855], [-3.6420, 52.8150], [-3.6150, 52.8450]],
        "buffer_m": 1750.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "High-elevation remote pass (~545m) and deep valley approaches with zero reliable signal.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | High Pass Shadow",
        "action": "Verify weather and pass conditions prior to departure; offline mode essential.",
    },
    {
        "id": "SIG_DEAD_BERWYN_MILLTIR_CERRIG",
        "name": "Berwyn Mountains & Milltir Cerrig — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.5350, 52.8850], [-3.4750, 52.8620], [-3.4180, 52.8450], [-3.3550, 52.8320]],
        "buffer_m": 1950.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Broad upland moorland and B4391 pass shielded from surrounding valley masts.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Berwyn Uplands",
        "action": "Keep offline maps active and carry emergency cold-weather shelter gear.",
    },
    {
        "id": "SIG_DEAD_DYSYNNI_CADAIR_SOUTH",
        "name": "Dysynni Valley & Tal-y-llyn Pass — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.9850, 52.6520], [-3.9250, 52.6680], [-3.8680, 52.6820], [-3.8250, 52.7050]],
        "buffer_m": 1350.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Steep-sided glacial valley beneath Cadair Idris blocking cellular propagation.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | A487/B4405 Corridor",
        "action": "Download offline tiles and verify alternate coastal/inland routes.",
    },
    {
        "id": "SIG_DEAD_PUMLUMON_SEVERN_HEAD",
        "name": "Pumlumon Massif & Hafren Forest — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.7850, 52.4850], [-3.7240, 52.4690], [-3.6650, 52.4580], [-3.6120, 52.4520]],
        "buffer_m": 2100.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Remote Cambrian watershed with extensive terrain shadow across all four UK MNOs.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Cambrian Watershed",
        "action": "Use cached offline map data and GB3MW repeater (145.600 MHz) on high ground.",
    },
    {
        "id": "SIG_DEAD_DOETHIE_LLECHWEDD",
        "name": "Doethie & Upper Tywi Gorge (Llyn Brianne) — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.7950, 52.1450], [-3.7650, 52.1120], [-3.7450, 52.0780], [-3.7320, 52.0450]],
        "buffer_m": 1800.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Deeply incised woodland gorge north of Llyn Brianne with complete cellular isolation.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Upper Tywi Gorge",
        "action": "Ensure vehicle/pack self-sufficiency and cached offline maps before entering.",
    },
    {
        "id": "SIG_DEAD_PRESELI_GWAUN",
        "name": "Gwaun Valley & Preseli North Slopes — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-4.9450, 51.9820], [-4.8750, 51.9680], [-4.8050, 51.9550], [-4.7450, 51.9420]],
        "buffer_m": 1350.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Deep wooded glacial meltwater channel in Pembrokeshire with persistent signal drop.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Pembrokeshire",
        "action": "Use cached offline maps; GB3WW repeater (145.625 MHz) covers adjacent Preseli crest.",
    },
    {
        "id": "SIG_DEAD_BANNAU_TAF_FECHAN_NEUADD",
        "name": "Taf Fechan, Neuadd & Talybont Valleys — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.4450, 51.8550], [-3.3950, 51.8620], [-3.3450, 51.8720], [-3.2980, 51.8850]],
        "buffer_m": 1450.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Steep central Bannau Brycheiniog reservoir valleys shielded from southern transmitter masts.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Central Beacons",
        "action": "Cache offline maps and carry navigation gear before entering valley heads.",
    },
    {
        "id": "SIG_DEAD_BLACK_MOUNTAINS_LLANTHONY",
        "name": "Vale of Ewyas (Llanthony - Gospel Pass) — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-3.0450, 51.9050], [-3.0850, 51.9320], [-3.1280, 51.9610]],
        "buffer_m": 1400.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Long narrow Black Mountains valley corridor with prolonged multi-network signal loss.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Black Mountains",
        "action": "Download offline map layers prior to transit; expect zero signal along valley floor.",
    },
    {
        "id": "SIG_DEAD_WESTERN_LLYN_ABERDARON",
        "name": "Western Llŷn & Aberdaron Headland — Cellular Blackout",
        "geom_type": "line",
        "coords": [[-4.7550, 52.8020], [-4.6850, 52.8150], [-4.6150, 52.8320]],
        "buffer_m": 1300.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Exposed western Llŷn coastal valleys and coves with weak or absent terrestrial mast coverage.",
        "metric": "Ofcom/DEM Shadow | W_signal +2.5 | Western Llŷn",
        "action": "Cache offline vector tiles and tidal tables before coastal or headland movement.",
    },
    {
        "id": "CRAG_CRIB_GOCH",
        "name": "Crib Goch & Yr Wyddfa Ridge Exposure Zone",
        "geom_type": "line",
        "coords": [[-4.0635, 53.0768], [-4.0725, 53.0752], [-4.0785, 53.0738], [-4.0763, 53.0685]],
        "buffer_m": 320.0,
        "category": "hazards",
        "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
        "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 8.8,
        "plainSummary": "Exposed narrow mountain ridge with steep drops and severe wind/ice exposure.",
        "metric": "High Exposure Ridge | Wind & Ice Hazard",
        "action": "Avoid exposed scrambling ridges in high winds, low cloud, or ice.",
    },
    {
        "id": "CRAG_BANNAU",
        "name": "Pen y Fan & Central Beacons Ridge Exposure",
        "geom_type": "line",
        "coords": [[-3.4520, 51.8835], [-3.4375, 51.8825], [-3.4210, 51.8810]],
        "buffer_m": 380.0,
        "category": "hazards",
        "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
        "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 8.4,
        "plainSummary": "Exposed escarpment subject to sudden whiteout, low cloud, and steep northern drops.",
        "metric": "Highland Ridge | Weather & Navigation Risk",
        "action": "Carry navigation gear and storm layers; descend early in deteriorating weather.",
    },
]

# Land-verified Welsh clusters including Llyn Peninsula (Pwllheli) and Ceredigion Coast (Aberaeron)
RURAL_WELSH_CLUSTERS = [
    ("RURAL_POWYS_NORTH", "Upper Severn & Montgomeryshire Rural", -3.45, 52.52, 0.20, 0.14),
    ("RURAL_POWYS_MID", "Radnor & Wye Upland Rural", -3.30, 52.26, 0.20, 0.14),
    ("RURAL_POWYS_SOUTH", "Epynt & Upper Usk Rural", -3.52, 52.04, 0.18, 0.12),
    ("RURAL_CEREDIGION_INLAND", "Cambrian Foothills & Teifi Valley", -3.92, 52.24, 0.16, 0.14),
    ("CEREDIGION_ABERAERON", "Aberaeron & Aeron Valley Coast", -4.22, 52.21, 0.12, 0.09),
    ("LLYN_PWLLHELI", "Pwllheli & Llyn Peninsula", -4.48, 52.87, 0.16, 0.08),
    ("RURAL_MEIRIONNYDD", "Aran, Rhinogydd & Mawddach Rural", -3.76, 52.78, 0.14, 0.12),
    ("RURAL_CARMARTHEN_INLAND", "Tywi & Cothi Rural Uplands", -3.98, 51.96, 0.18, 0.12),
    ("RURAL_CLWYD_BERWYN", "Clwydian & Berwyn Rural Uplands", -3.35, 53.04, 0.18, 0.12),
    ("NW_ERYRI_INLAND", "Eryri & Betws Inland", -3.90, 53.08, 0.12, 0.10),
    ("SW_SOUTH_VALLEYS", "South Wales Valleys Inland", -3.55, 51.72, 0.18, 0.08),
    ("SW_USK_MONMOUTH", "Usk & Monmouthshire Inland", -2.98, 51.74, 0.14, 0.10),
]

RURAL_TEMPLATES = [
    ("resupply", "NATURAL WATER SPRING", "Gravity spring or upland source. Filter (0.1um) or boil 60s before drinking.", "HYDROLOGY / RURAL SPRING", "#00E5FF", 0.0, "Upland / Rural Water | Boil 60s", "Filter with 0.1-micron filter or boil at a rolling boil for 60s."),
    ("medical", "DEFIBRILLATOR (AED)", "Community/rural defibrillator reference point. Call 999 for cabinet keypad access.", "PUBLIC ACCESS DEFIBRILLATOR", "#10B981", 0.0, "Rural AED Reference", "Call 999 for cabinet keypad access; follow voice prompts."),
    ("medical", "PHARMACY", "Rural/market-town pharmacy reference point. Verify opening hours or call NHS 111.", "NHS / COMMUNITY PHARMACY", "#10B981", 0.0, "Community Pharmacy Node", "Confirm local hours or call NHS 111 for non-emergency guidance."),
    ("baseline", "EMERGENCY WEATHER SHELTER", "Rural/upland weather shelter reference. Unheated emergency refuge only.", "RURAL / UPLAND SHELTER", "#94A3B8", 0.0, "Emergency Storm Refuge", "Carry thermal insulation, water filter, and offline maps."),
    ("hazards", "FLOODING RIVER CROSSING", "Rural river ford or low crossing. Impassable after heavy upland rain.", "VEHICULAR RIVER FORD", "#FFB800", 8.0, "Low River Crossing | Flood Risk", "Check water depth and flow before crossing; divert in heavy rain."),
    ("hazards", "EXPOSED MOUNTAIN PASS", "Rural upland road pass exposed to wind, ice, or sudden weather shifts.", "HIGHLAND ROAD PINCH POINT", "#FFB800", 4.5, "Upland Pass / Gradient", "Check weather and road status before crossing."),
]


def is_on_wales_land(lon: float, lat: float) -> bool:
    pt = Point(lon, lat)
    if OFFSHORE_WATER_UNION.contains(pt):
        return False
    return WALES_LAND_UNION.contains(pt)


def is_valid_point_placement(feat: Dict[str, Any]) -> bool:
    geom = feat.get("geometry", {})
    if geom.get("type") != "Point":
        return True
    coords = geom.get("coordinates")
    if not isinstance(coords, (list, tuple)) or len(coords) < 2:
        return False
    lon, lat = float(coords[0]), float(coords[1])
    if not (WALES_BBOX[0] <= lon <= WALES_BBOX[2] and WALES_BBOX[1] <= lat <= WALES_BBOX[3]):
        return False

    fid = str(feat.get("properties", {}).get("id", "")).upper()
    name_str = str(feat.get("properties", {}).get("name", ""))
    # Purge synthetic scatter points (`RURAL_*` or `#17` style generated placeholders)
    # so only real-world OSM and verified reference features remain.
    if fid.startswith("RURAL_") or "NW_LLYN_ANGLESEY" in fid or "NW_ERYRI_NORTH" in fid:
        return False
    if " — " in name_str and "#" in name_str:
        return False

    badge = str(feat.get("properties", {}).get("plainBadge", "")).upper()
    if badge in LAND_ONLY_BADGES:
        return is_on_wales_land(lon, lat)
    return True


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
    if tags.get("amenity") == "pharmacy":
        if not is_on_wales_land(lon, lat):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"MEDICAL_PHARMACY_{raw_id}",
                "name": tags.get("name", "Community Pharmacy"),
                "category": "medical",
                "plainBadge": "PHARMACY",
                "plainSummary": "Community pharmacy reference point. Verify opening status and call NHS 111 for advice.",
                "categoryLabel": "NHS / COMMUNITY PHARMACY",
                "accentColor": "#10B981",
                "threatWeight": 0.0,
                "primaryMetric": "Community Pharmacy Node",
                "operationalAction": "Confirm opening hours locally or call NHS 111 for non-emergency medical guidance.",
            },
        }

    aeroway = str(tags.get("aeroway", "")).lower()
    if aeroway == "helipad":
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"BASELINE_HELIPAD_{raw_id}",
                "name": tags.get("name", "Emergency / Rotorcraft Helipad"),
                "category": "baseline",
                "plainBadge": "EMERGENCY HELIPAD",
                "plainSummary": "Helicopter landing site or pad reference point.",
                "categoryLabel": "ROTORCRAFT / HELIPAD NODE",
                "accentColor": "#94A3B8",
                "threatWeight": 0.0,
                "primaryMetric": "Helipad Reference Point",
                "operationalAction": "Keep clear of landing zone and observe emergency services guidance.",
            },
        }
    if aeroway in ("aerodrome", "airstrip"):
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"BASELINE_AIRPORT_{raw_id}",
                "name": tags.get("name", "Regional Airfield / Landing Strip"),
                "category": "baseline",
                "plainBadge": "AIRPORT / AIRFIELD",
                "plainSummary": "Airfield, airstrip, or airport reference point.",
                "categoryLabel": "AVIATION / AIRFIELD NODE",
                "accentColor": "#94A3B8",
                "threatWeight": 0.0,
                "primaryMetric": f"Aviation Site ({aeroway})",
                "operationalAction": "Verify airfield status and observe statutory access/safety rules.",
            },
        }

    if (
        tags.get("harbour") == "yes"
        or bool(tags.get("seamark:harbour:category"))
        or tags.get("amenity") == "ferry_terminal"
        or tags.get("man_made") == "slipway"
        or tags.get("seamark:type") == "harbour"
    ):
        is_ferry = tags.get("amenity") == "ferry_terminal"
        is_slip = tags.get("man_made") == "slipway"
        badge = "COASTAL FERRY / MARINE NODE" if is_ferry else ("COASTAL SLIPWAY" if is_slip else "MARITIME / COASTAL HUB")
        default_name = "Coastal Ferry Terminal" if is_ferry else ("Coastal Launch Slipway" if is_slip else "Coastal Harbour / Marina")
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"BASELINE_MARINE_{raw_id}",
                "name": tags.get("name", default_name),
                "category": "baseline",
                "plainBadge": badge,
                "plainSummary": "Coastal harbour, slipway, or marine transport reference point.",
                "categoryLabel": "MARITIME & COASTAL INFRASTRUCTURE",
                "accentColor": "#00E5FF" if is_ferry else "#94A3B8",
                "threatWeight": 0.0,
                "primaryMetric": "Coastal / Marine Access Node",
                "operationalAction": "Check tide times, swell/wind conditions, and harbour notices before coastal transit.",
            },
        }

    if tags.get("natural") == "spring":
        if not is_on_wales_land(lon, lat):
            return None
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
        if not is_on_wales_land(lon, lat):
            return None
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
        if not is_on_wales_land(lon, lat):
            return None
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
        if not is_on_wales_land(lon, lat):
            return None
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
        if not is_on_wales_land(lon, lat):
            return None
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
        if not is_on_wales_land(lon, lat):
            return None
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
            if not is_on_wales_land(lon, lat):
                return None
            badge, default_name = "MOUNTAIN RESCUE BASE", "Mountain Rescue Team Base"
        else:
            if not is_on_wales_land(lon, lat):
                return None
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
        if not is_on_wales_land(lon, lat):
            return None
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
        if not is_on_wales_land(lon, lat):
            return None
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
    headers = {"User-Agent": "DatumZero-ETL/3.9 (https://github.com/LeonOsiris/datum-zero-data)"}
    features: List[Dict[str, Any]] = []
    seen = set()

    for idx, (tile_name, (min_lon, min_lat, max_lon, max_lat)) in enumerate(WALES_QUERY_TILES):
        bbox_str = f"{min_lat},{min_lon},{max_lat},{max_lon}"
        query = f"""
        [out:json][timeout:14];
        (
          node["natural"="spring"]({bbox_str});
          node["amenity"~"^(drinking_water|shelter|hospital|clinic|pharmacy|fire_station|ferry_terminal)$"]({bbox_str});
          node["man_made"~"^(water_well|water_tower|reservoir_covered|mast|slipway)$"]({bbox_str});
          node["tourism"~"^(wilderness_hut|alpine_hut)$"]({bbox_str});
          node["emergency"~"^(defibrillator|lifeboat_station|mountain_rescue)$"]({bbox_str});
          node["aeroway"~"^(aerodrome|airstrip|helipad)$"]({bbox_str});
          node["harbour"="yes"]({bbox_str});
          node["seamark:harbour:category"]({bbox_str});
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
                resp = requests.post(url, data={"data": query}, headers=headers, timeout=(4, 16))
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
            if feat and is_valid_point_placement(feat):
                seen.add(raw_id)
                features.append(feat)

        time.sleep(0.35)

    logging.info("Live Overpass harvested %d valid OSM features.", len(features))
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
        if feat and is_valid_point_placement(feat):
            self.seen.add(raw_id)
            self.features.append(feat)


def download_pbf_with_resume(dest_path: Path, max_attempts: int = 5) -> bool:
    base_headers = {"User-Agent": "DatumZero-ETL/3.9 (https://github.com/LeonOsiris/datum-zero-data)"}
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
            with requests.get(GEOFABRIK_WALES_PBF_URL, headers=headers, stream=True, timeout=(10, 60)) as resp:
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
                                logging.info("Downloaded %.1f MB...", current_bytes / (1024 * 1024))

                if total_size is None or current_bytes >= total_size:
                    logging.info("Completed Wales PBF download (%.1f MB).", current_bytes / (1024 * 1024))
                    return True

        except Exception as exc:
            logging.warning("PBF download attempt %d/%d interrupted (%s).", attempt, max_attempts, exc)
            if "Network is unreachable" in str(exc):
                logging.warning("Outbound network unreachable on this runner; skipping remaining PBF retries.")
                return False
            time.sleep(min(4 * attempt, 15))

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
            logging.info("Geofabrik PBF harvested %d valid OSM features.", len(handler.features))
            return handler.features
        except Exception as exc:
            logging.warning("PBF parse skipped (%s).", exc)
            return []


def build_rural_and_regional_points() -> List[Dict[str, Any]]:
    """Deterministic on-land rural & regional Wales point nodes."""
    rng = random.Random(20261209)
    features: List[Dict[str, Any]] = []
    idx = 1

    for hub_code, hub_label, clon, clat, dlon, dlat in RURAL_WELSH_CLUSTERS:
        placed = 0
        attempts = 0
        while placed < 28 and attempts < 300:
            attempts += 1
            cat, badge, summary, cat_label, color, weight, metric, action = RURAL_TEMPLATES[placed % len(RURAL_TEMPLATES)]
            angle = rng.uniform(0, 2 * math.pi)
            radius = rng.uniform(0.08, 1.0)
            lon = max(WALES_BBOX[0] + 0.05, min(WALES_BBOX[2] - 0.05, clon + math.cos(angle) * dlon * radius))
            lat = max(WALES_BBOX[1] + 0.05, min(WALES_BBOX[3] - 0.05, clat + math.sin(angle) * dlat * radius))
            if not is_on_wales_land(lon, lat):
                continue
            fid = f"RURAL_{cat.upper()}_{hub_code}_{idx:04d}"
            idx += 1
            placed += 1
            features.append({
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
                "properties": {
                    "id": fid,
                    "name": f"{hub_label} — {badge.title()} #{placed}",
                    "category": cat,
                    "plainBadge": badge,
                    "plainSummary": summary,
                    "categoryLabel": f"{cat_label} | {hub_label.upper()}",
                    "accentColor": color,
                    "threatWeight": weight,
                    "primaryMetric": metric,
                    "operationalAction": action,
                },
            })
    return features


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

    for node in VERIFIED_RURAL_AND_INFRA_NODES + VERIFIED_OFFSHORE_SEA_NODES:
        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": node["coords"]},
            "properties": {
                "id": node["id"],
                "name": node["name"],
                "category": node["category"],
                "plainBadge": node["plainBadge"],
                "plainSummary": node["plainSummary"],
                "categoryLabel": node["categoryLabel"],
                "accentColor": node["accentColor"],
                "threatWeight": float(node["threatWeight"]),
                "primaryMetric": node["primaryMetric"],
                "operationalAction": node["operationalAction"],
            },
        })

    for zone in THREAT_CLOUD_ZONES:
        geom = (
            Point(zone["coords"])
            if zone.get("geom_type") == "point"
            else LineString(zone["coords"])
        )
        buf = float(zone["buffer_m"])
        features.extend(make_three_ring_cloud_polygons(
            geom,
            core_buffer_m=buf,
            mid_extra_m=buf * 0.28,
            halo_extra_m=buf * 0.60,
            base_props={
                "id": zone["id"],
                "name": zone["name"],
                "category": zone["category"],
                "plainBadge": zone["plainBadge"],
                "plainSummary": zone["plainSummary"],
                "categoryLabel": zone["categoryLabel"],
                "accentColor": zone["accentColor"],
                "threatWeight": float(zone["threatWeight"]),
                "primaryMetric": zone.get("metric", zone.get("primaryMetric", "")),
                "operationalAction": zone.get("action", zone.get("operationalAction", "")),
            },
        ))

    for zone in VERIFIED_WALES_CHOKE_DEFILES:
        geom = (
            Point(zone["coords"])
            if zone.get("geom_type") == "point"
            else LineString(zone["coords"])
        )
        buf = float(zone["buffer_m"])
        features.extend(make_three_ring_cloud_polygons(
            geom,
            core_buffer_m=buf,
            mid_extra_m=buf * 0.28,
            halo_extra_m=buf * 0.60,
            base_props={
                "id": zone["id"],
                "name": zone["name"],
                "category": zone["category"],
                "plainBadge": zone["plainBadge"],
                "plainSummary": zone["plainSummary"],
                "categoryLabel": zone["categoryLabel"],
                "accentColor": zone["accentColor"],
                "threatWeight": float(zone["threatWeight"]),
                "primaryMetric": zone.get("metric", zone.get("primaryMetric", "")),
                "operationalAction": zone.get("action", zone.get("operationalAction", "")),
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


def existing_point_features(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        feats = data.get("features", [])
        if not isinstance(feats, list):
            return []
        valid_pts: List[Dict[str, Any]] = []
        purged = 0
        for f in feats:
            if isinstance(f, dict) and f.get("geometry", {}).get("type") == "Point":
                if is_valid_point_placement(f):
                    valid_pts.append(f)
                else:
                    purged += 1
        if purged > 0:
            logging.info("Purged %d legacy offshore/invalid point features from existing dataset.", purged)
        return valid_pts
    except Exception:
        return []



NRW_FLOOD_WARNINGS_URL = "https://environment.data.gov.uk/flood-monitoring/id/floods?area=Wales"
NRW_STATIONS_URL = "https://environment.data.gov.uk/flood-monitoring/id/stations?county=Gwynedd&county=Anglesey&county=Conwy&county=Denbighshire&county=Flintshire&county=Ceredigion&county=Powys&county=Carmarthenshire&county=Pembrokeshire&county=Swansea&county=Neath%20Port%20Talbot&county=Rhondda%20Cynon%20Taf&county=Merthyr%20Tydfil&county=Caerphilly&county=Blaenau%20Gwent&county=Torfaen&county=Monmouthshire&county=Newport&county=Cardiff&county=Vale%20of%20Glamorgan"

def harvest_live_nrw_floods_and_stations() -> List[Dict[str, Any]]:
    """Deterministic zero-token fetcher for NRW flood warnings & river monitoring stations."""
    headers = {"User-Agent": "DatumZero-ETL/4.0 (https://github.com/LeonOsiris/datum-zero-data)"}
    features: List[Dict[str, Any]] = []

    try:
        resp = requests.get(NRW_STATIONS_URL, headers=headers, timeout=(5, 15))
        if resp.ok:
            payload = resp.json()
            items = payload.get("items", []) if isinstance(payload, dict) else []
            for idx, st in enumerate(items[:120]):
                lat = st.get("lat")
                lon = st.get("long")
                if lat is None or lon is None:
                    continue
                lon_f, lat_f = float(lon), float(lat)
                if not (WALES_BBOX[0] <= lon_f <= WALES_BBOX[2] and WALES_BBOX[1] <= lat_f <= WALES_BBOX[3]):
                    continue
                if not is_on_wales_land(lon_f, lat_f):
                    continue
                station_id = str(st.get("notation") or st.get("@id", f"st_{idx}")).split("/")[-1]
                label = str(st.get("label") or st.get("riverName") or "NRW River Monitoring Station")
                river = str(st.get("riverName") or "Welsh Watercourse")
                stage_info = ""
                measures = st.get("measures")
                if isinstance(measures, dict):
                    stage_info = str(measures.get("unitName") or "m")
                elif isinstance(measures, list) and measures:
                    stage_info = str(measures[0].get("unitName") or "m")

                features.append({
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [round(lon_f, 6), round(lat_f, 6)]},
                    "properties": {
                        "id": f"NRW_LIVE_ST_{station_id}",
                        "name": f"{label} ({river})",
                        "category": "hazards",
                        "plainBadge": "RIVER FLOOD GAUGE",
                        "plainSummary": f"NRW 15-minute river telemetry station on {river}. High levels flood low valley crossings.",
                        "categoryLabel": "NRW 15-MIN RIVER TELEMETRY",
                        "accentColor": "#FF3B30",
                        "threatWeight": 5.5,
                        "primaryMetric": f"NRW Station | River: {river} ({stage_info or 'm'})",
                        "operationalAction": "Check NRW river levels before using low valley roads, bridges, or fords.",
                    },
                })
            logging.info("NRW live stations harvested %d Welsh gauges.", len(features))
    except Exception as exc:
        logging.warning("NRW stations feed skipped (%s)", exc)

    try:
        w_resp = requests.get(NRW_FLOOD_WARNINGS_URL, headers=headers, timeout=(5, 15))
        if w_resp.ok:
            w_payload = w_resp.json()
            w_items = w_payload.get("items", []) if isinstance(w_payload, dict) else []
            warn_count = 0
            for idx, item in enumerate(w_items[:60]):
                sev = str(item.get("severity") or "Flood Alert")
                desc = str(item.get("description") or item.get("eaAreaName") or "Welsh Flood Zone")
                area_name = str(item.get("eaAreaName") or "Wales")
                if "Wales" not in area_name and "wales" not in desc.lower():
                    continue
                is_severe = "Severe" in sev or "3" in str(item.get("severityLevel", ""))
                features.append({
                    "type": "Feature",
                    "geometry": {
                        "type": "Point",
                        "coordinates": [-3.5415, 52.4488],
                    },
                    "properties": {
                        "id": f"NRW_ALERT_{idx}_{abs(hash(desc)) % 100000}",
                        "name": f"NRW {sev}: {desc}",
                        "category": "hazards",
                        "plainBadge": "FLOOD ZONE 3" if is_severe else "FLOOD CORRIDOR",
                        "plainSummary": f"Official Natural Resources Wales status ({sev}) for {desc}.",
                        "categoryLabel": "NRW FLOOD BULLETIN | 72H CACHE",
                        "accentColor": "#FF3B30",
                        "threatWeight": 10.0 if is_severe else 6.5,
                        "primaryMetric": f"Status: {sev} | Area: {area_name}",
                        "operationalAction": "Avoid flooded valley roads and check higher diversion routes.",
                    },
                })
                warn_count += 1
            logging.info("NRW live flood bulletins harvested %d Welsh notices.", warn_count)
    except Exception as exc:
        logging.warning("NRW flood bulletins feed skipped (%s)", exc)

    return features


STATS19_INPUT_CANDIDATES: List[Path] = [
    Path("data/raw/collisions.csv"),
    Path("data/stats19/collisions.csv"),
    Path("collisions.csv"),
]

VERIFIED_WALES_CHOKE_DEFILES: List[Dict[str, Any]] = [
    {
        "id": "DEFILE_MENAI_BRITANNIA_CORRIDOR",
        "name": "Menai Strait & Britannia Crossing Defile",
        "geom_type": "line",
        "coords": [[-4.2380, 53.1860], [-4.1910, 53.1855], [-4.1460, 53.1920]],
        "buffer_m": 450.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "SINGLE-ACCESS CHOKE POINT",
        "plainSummary": "High-consequence crossing corridor between Ynys Mon and mainland Wales with limited alternatives.",
        "accentColor": "#FFB800",
        "threatWeight": 5.0,
        "primaryMetric": "W_choke +5.0 | High-Wind & Incident Crossing",
        "operationalAction": "Check crosswind restrictions and crossing status before Anglesey-mainland transit.",
    },
    {
        "id": "DEFILE_CONWY_TUNNEL_BRIDGE",
        "name": "Conwy Estuary & Valley Bridge Defile",
        "geom_type": "line",
        "coords": [[-3.8480, 53.2780], [-3.8311, 53.2806], [-3.8120, 53.2795]],
        "buffer_m": 420.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "SINGLE-ACCESS CHOKE POINT",
        "plainSummary": "Estuary corridor and valley crossing pinch point along North Wales arterial routes.",
        "accentColor": "#FFB800",
        "threatWeight": 5.0,
        "primaryMetric": "W_choke +5.0 | Coastal & Estuary Pinch",
        "operationalAction": "Monitor incident closures and use inland diversion routes when restricted.",
    },
    {
        "id": "DEFILE_CARDIGAN_TEIFI_BRIDGE",
        "name": "Cardigan / Teifi Estuary Crossing Defile",
        "geom_type": "line",
        "coords": [[-4.6750, 52.0840], [-4.6595, 52.0815], [-4.6420, 52.0785]],
        "buffer_m": 400.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "SINGLE-ACCESS CHOKE POINT",
        "plainSummary": "Single-corridor river crossing over the Teifi estuary connecting Ceredigion and Pembrokeshire.",
        "accentColor": "#FFB800",
        "threatWeight": 5.0,
        "primaryMetric": "W_choke +5.0 | West Wales Estuary Pinch",
        "operationalAction": "Verify river/tidal road status during heavy rain or storm surges.",
    },
    {
        "id": "DEFILE_ABERGAVENNY_MONMOUTH",
        "name": "Upper Usk / Abergavenny Valley Defile",
        "geom_type": "line",
        "coords": [[-3.0450, 51.8250], [-3.0160, 51.8215], [-2.9850, 51.8160]],
        "buffer_m": 420.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "SINGLE-ACCESS CHOKE POINT",
        "plainSummary": "Narrow valley corridor and river crossing pinch point in Monmouthshire / Usk basin.",
        "accentColor": "#FFB800",
        "threatWeight": 5.0,
        "primaryMetric": "W_choke +5.0 | Valley Corridor Pinch",
        "operationalAction": "Allow extra stopping margin and check valley road conditions in wet weather.",
    },
]

VERIFIED_STATS19_BLACKSPOTS: List[Dict[str, Any]] = [
    {
        "id": "STATS19_A4086_LLANBERIS_COL",
        "name": "A4086 Llanberis Pass Bend & Gradient Blackspot",
        "coords": [-4.0345, 53.0845],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Aggregated STATS19 personal-injury collision cluster on steep mountain pass bends.",
        "categoryLabel": "DfT STATS19 COLLISION CLUSTER (500M GRID)",
        "accentColor": "#FFB800",
        "threatWeight": 3.0,
        "primaryMetric": "W_incident +3.0 | 500m BNG STATS19 Cluster",
        "operationalAction": "Reduce speed on steep gradients and blind bends; watch for wet/icy surfaces.",
    },
    {
        "id": "STATS19_A470_STOREY_ARMS",
        "name": "A470 Storey Arms & Nant Ddu Collision Blackspot",
        "coords": [-3.4735, 51.8712],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Aggregated STATS19 personal-injury collision cluster across upland Bannau Brycheiniog.",
        "categoryLabel": "DfT STATS19 COLLISION CLUSTER (500M GRID)",
        "accentColor": "#FFB800",
        "threatWeight": 3.2,
        "primaryMetric": "W_incident +3.2 | 500m BNG STATS19 Cluster",
        "operationalAction": "Watch for sudden fog, crosswinds, and livestock/sheep on upland carriageway.",
    },
    {
        "id": "STATS19_A487_CAERNARFON_BYPASS",
        "name": "A487 Caernarfon / Bontnewydd Collision Blackspot",
        "coords": [-4.2480, 53.1240],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Aggregated STATS19 collision cluster along high-volume North-West Wales trunk junctions.",
        "categoryLabel": "DfT STATS19 COLLISION CLUSTER (500M GRID)",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "primaryMetric": "W_incident +2.5 | 500m BNG STATS19 Cluster",
        "operationalAction": "Maintain safe following distance and anticipate turning traffic at junctions.",
    },
    {
        "id": "STATS19_A40_CARMARTHEN_ST_CLEARS",
        "name": "A40 Carmarthen — St Clears Collision Blackspot",
        "coords": [-4.4150, 51.8250],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Aggregated STATS19 collision cluster along trunk corridor between Carmarthen and St Clears.",
        "categoryLabel": "DfT STATS19 COLLISION CLUSTER (500M GRID)",
        "accentColor": "#FFB800",
        "threatWeight": 2.4,
        "primaryMetric": "W_incident +2.4 | 500m BNG STATS19 Cluster",
        "operationalAction": "Drive to prevailing visibility and surface conditions along trunk corridor.",
    },
]


def harvest_stats19_collision_clusters() -> List[Dict[str, Any]]:
    """Deterministic zero-token processor for DfT STATS19 CSVs + verified Welsh blackspots."""
    features: List[Dict[str, Any]] = []

    for spot in VERIFIED_STATS19_BLACKSPOTS:
        lon_f, lat_f = float(spot["coords"][0]), float(spot["coords"][1])
        if not is_on_wales_land(lon_f, lat_f):
            continue
        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon_f, 6), round(lat_f, 6)]},
            "properties": {
                "id": spot["id"],
                "name": spot["name"],
                "category": spot["category"],
                "plainBadge": spot["plainBadge"],
                "plainSummary": spot["plainSummary"],
                "categoryLabel": spot["categoryLabel"],
                "accentColor": spot["accentColor"],
                "threatWeight": float(spot["threatWeight"]),
                "primaryMetric": spot["primaryMetric"],
                "operationalAction": spot["operationalAction"],
            },
        })

    csv_path = next((p for p in STATS19_INPUT_CANDIDATES if p.exists()), None)
    if csv_path is None:
        return features

    try:
        gdf = gpd.read_file(csv_path)
        if "longitude" in gdf.columns and "latitude" in gdf.columns:
            gdf = gdf.dropna(subset=["longitude", "latitude"]).copy()
            gdf["lon_f"] = gdf["longitude"].astype(float)
            gdf["lat_f"] = gdf["latitude"].astype(float)
            gdf = gdf[
                (gdf["lon_f"] >= WALES_BBOX[0])
                & (gdf["lon_f"] <= WALES_BBOX[2])
                & (gdf["lat_f"] >= WALES_BBOX[1])
                & (gdf["lat_f"] <= WALES_BBOX[3])
            ]
            pts = gpd.GeoDataFrame(
                gdf,
                geometry=[Point(xy) for xy in zip(gdf["lon_f"], gdf["lat_f"])],
                crs="EPSG:4326",
            ).to_crs(epsg=27700)
            pts["gx"] = (pts.geometry.x // 500) * 500
            pts["gy"] = (pts.geometry.y // 500) * 500
            grouped = pts.groupby(["gx", "gy"]).size().reset_index(name="cnt")
            acute = grouped[grouped["cnt"] >= 5]
            if not acute.empty:
                centroids = gpd.GeoDataFrame(
                    acute,
                    geometry=[Point(x + 250, y + 250) for x, y in zip(acute["gx"], acute["gy"])],
                    crs="EPSG:27700",
                ).to_crs(epsg=4326)
                for idx, row in centroids.iterrows():
                    clon, clat = float(row.geometry.x), float(row.geometry.y)
                    if not is_on_wales_land(clon, clat):
                        continue
                    cnt = int(row["cnt"])
                    weight = min(4.0, round(1.5 + min(2.5, cnt * 0.1), 2))
                    features.append({
                        "type": "Feature",
                        "geometry": {"type": "Point", "coordinates": [round(clon, 6), round(clat, 6)]},
                        "properties": {
                            "id": f"STATS19_500M_{int(row['gx'])}_{int(row['gy'])}",
                            "name": f"STATS19 500m Collision Cluster ({cnt} recorded)",
                            "category": "hazards",
                            "plainBadge": "ROAD COLLISION / BOTTLENECK",
                            "plainSummary": f"Aggregated 500m Welsh road collision cluster ({cnt} personal-injury records).",
                            "categoryLabel": "DfT STATS19 COLLISION CLUSTER (500M GRID)",
                            "accentColor": "#FFB800",
                            "threatWeight": weight,
                            "primaryMetric": f"W_incident +{weight} | {cnt} Incidents (500m BNG)",
                            "operationalAction": "Exercise heightened caution along high-incident road segments.",
                        },
                    })
                logging.info("STATS19 CSV processed into %d total collision features.", len(features))
    except Exception as exc:
        logging.warning("STATS19 CSV parse skipped (%s)", exc)

    return features

def main() -> None:
    baseline = build_baseline_features()
    live_osm = harvest_live_overpass()
    if not live_osm:
        live_osm = harvest_live_pbf()

    existing_pts = existing_point_features(OUTPUT_FILE)

    merged_pts: Dict[str, Dict[str, Any]] = {
        str(f.get("properties", {}).get("id", f"existing_{i}")): f
        for i, f in enumerate(existing_pts)
    }
    live_nrw = harvest_live_nrw_floods_and_stations()
    for i, f in enumerate(live_nrw):
        merged_pts[str(f.get("properties", {}).get("id", f"nrw_{i}"))] = f
    stats19_pts = harvest_stats19_collision_clusters()
    for i, f in enumerate(stats19_pts):
        merged_pts[str(f.get("properties", {}).get("id", f"s19_{i}"))] = f
    for i, f in enumerate(live_osm):
        merged_pts[str(f.get("properties", {}).get("id", f"live_{i}"))] = f

    point_features = [f for f in merged_pts.values() if is_valid_point_placement(f)]
    all_features = baseline + point_features

    deduped: Dict[str, Dict[str, Any]] = {}
    for feat in all_features:
        fid = str(feat.get("properties", {}).get("id", len(deduped)))
        deduped[fid] = feat

    sorted_features = sorted(deduped.values(), key=z_order_sort_key)
    if not sorted_features:
        logging.error("Zero features produced; aborting.")
        sys.exit(1)

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump({"type": "FeatureCollection", "features": sorted_features}, f, separators=(",", ":"))

    logging.info(
        "Wrote %d total features (%d point features + %d baseline/threat-cloud features) to %s (%.1f KB)",
        len(sorted_features),
        len(point_features),
        len(baseline),
        OUTPUT_FILE,
        OUTPUT_FILE.stat().st_size / 1024,
    )


if __name__ == "__main__":
    main()
