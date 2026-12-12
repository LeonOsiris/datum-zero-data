"""
pipelines/build_wales_resilience_layer.py
Deterministic zero-token spatial ETL for Datum Zero (Wales).
- Purges land-only point categories (pharmacies, springs, river fords, shelters, AEDs,
  hospitals/clinics, mountain passes) that sit out at sea.
- Populates inland/land-verified rural & regional Welsh resilience points.
- Adds legitimate offshore installations & major sea/navigation buoys in Welsh/Irish Sea
  and Bristol Channel waters (framed strictly around civil protection & maritime safety).
- Preserves existing valid point & polygon features when live endpoints are unreachable.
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
from shapely.geometry import LineString, MultiPolygon, Point, Polygon, box, mapping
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

# Point badges that represent terrestrial/on-land features and must never appear out at sea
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
    "WATERFALL",
    "PETROL STATION",
    "RAIL STATION",
    "SUPERMARKET",
    "FOOD STORE",
    "PUB",
    "RESTAURANT",
    "CAFE & TAKEAWAY",
    "HOTEL",
    "HOSTELS/B&B'S",
    "HOSTEL",
    "GUEST HOUSE / B&B",
    "CAMPING",
    "CAMP SITE / CARAVAN",
    "REST POINT",
    "MECHANICS GARAGE",
    "GARAGE / AUTO REPAIR",
    "POLICE STATION",
    "PUBLIC TOILETS",
    "SEWAGE WORKS",
    "COMMUNITY CENTRE",
    "PUBLIC PARK / GREENSPACE",
}

# Approximate Wales mainland & Anglesey land polygons (with ~1.5 km coastal buffer)
# used to keep land-only points out of the Irish Sea, Caernarfon Bay, and Bristol Channel.
WALES_LAND_POLYGONS: List[Polygon] = [
    # Anglesey (Ynys Mon)
    Polygon([
        (-4.63, 53.26), (-4.55, 53.41), (-4.28, 53.42), (-4.12, 53.31),
        (-4.17, 53.19), (-4.38, 53.15), (-4.60, 53.20), (-4.63, 53.26),
    ]),
    # North-West Wales (Llyn, Eryri, Conwy, Denbighshire, Flintshire)
    Polygon([
        (-4.76, 52.78), (-4.58, 52.94), (-4.28, 53.15), (-4.14, 53.21),
        (-3.82, 53.32), (-3.45, 53.34), (-3.02, 53.33), (-2.95, 53.15),
        (-2.98, 52.85), (-3.45, 52.80), (-3.95, 52.75), (-4.35, 52.73),
        (-4.76, 52.78),
    ]),
    # Mid & Central Wales (Ceredigion, Powys, Meirionnydd)
    Polygon([
        (-4.32, 52.74), (-3.95, 52.76), (-3.45, 52.80), (-2.98, 52.85),
        (-3.02, 52.35), (-3.12, 51.95), (-3.75, 51.95), (-4.18, 52.08),
        (-4.24, 52.42), (-4.32, 52.74),
    ]),
    # South-West Wales (Pembrokeshire, Carmarthenshire, Gower)
    Polygon([
        (-5.32, 51.88), (-5.05, 52.05), (-4.35, 52.08), (-3.95, 51.95),
        (-4.35, 51.55), (-4.95, 51.61), (-5.28, 51.72), (-5.32, 51.88),
    ]),
    # South-East Wales (Swansea, Valleys, Cardiff, Newport, Monmouthshire)
    Polygon([
        (-4.28, 51.65), (-3.95, 51.95), (-3.12, 51.95), (-2.68, 51.85),
        (-2.72, 51.55), (-3.18, 51.39), (-3.75, 51.45), (-4.28, 51.65),
    ]),
]

WALES_LAND_UNION = unary_union(WALES_LAND_POLYGONS)

# Legitimate offshore installations & major sea/navigation buoys in Welsh & adjacent seas
VERIFIED_OFFSHORE_SEA_NODES: List[Dict[str, Any]] = [
    {
        "id": "SEA_INST_DOUGLAS_CCS",
        "name": "Liverpool Bay — Douglas Offshore Installation (HyNet)",
        "coords": [-3.5450, 53.5120],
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
        "coords": [-3.4680, 53.5480],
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
        "coords": [-3.6520, 53.3680],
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
    # --- VERIFIED WELSH WATERFALLS (Water section) ---
    {
        "id": "RESUPPLY_WF_ABER_FALLS",
        "name": "Aber Falls (Rhaeadr Fawr — Abergwyngregyn)",
        "coords": [-3.9968, 53.2188],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "120ft mountain waterfall on Afon Goch in northern Carneddau. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / WATERFALL | CARNEDDAU",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Perennial Mountain Waterfall | Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil 60s; watch wet rock near plunge pool.",
    },
    {
        "id": "RESUPPLY_WF_SWALLOW_FALLS",
        "name": "Swallow Falls (Rhaeadr Ewynnol — Betws-y-Coed)",
        "coords": [-3.8358, 53.0958],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "Multi-tier cascade on Afon Llugwy west of Betws-y-Coed. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / WATERFALL | CONWY VALLEY",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Afon Llugwy Cascade | Filter or Boil 60s",
        "operationalAction": "Keep clear of fast water in spate; filter or boil before drinking.",
    },
    {
        "id": "RESUPPLY_WF_CONWY_FALLS",
        "name": "Conwy Falls (Rhaeadr y Graig Lwyd — Penmachno)",
        "coords": [-3.7885, 53.0695],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "Gorge waterfall on the upper River Conwy near the A5/B4406 junction. Filter or boil 60s.",
        "categoryLabel": "HYDROLOGY / WATERFALL | UPPER CONWY",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upper River Conwy Gorge | Boil 60s",
        "operationalAction": "Steep gorge banks; filter or boil untreated river water before consumption.",
    },
    {
        "id": "RESUPPLY_WF_CEUNANT_MAWR",
        "name": "Ceunant Mawr Waterfall (Llanberis)",
        "coords": [-4.1292, 53.1128],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "100ft waterfall on Afon Arddu above Llanberis village. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / WATERFALL | LLANBERIS",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Afon Arddu Cascade | Filter or Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil 60s before drinking.",
    },
    {
        "id": "RESUPPLY_WF_WATKINS_FALLS",
        "name": "Watkin Path Cascades (Afon Cwm Llan — Eryri)",
        "coords": [-4.0585, 53.0425],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "Series of clear mountain cascades and pools on the southern flanks of Yr Wyddfa. Filter or boil 60s.",
        "categoryLabel": "HYDROLOGY / WATERFALL | NANTGWYNANT",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upland Cascades | Filter or Boil 60s",
        "operationalAction": "Filter or boil 60s before drinking; avoid high flow after heavy rain.",
    },
    {
        "id": "RESUPPLY_WF_RHAEADR_DU_MAENTWROG",
        "name": "Rhaeadr Ddu & Coed Felinrhyd Cascades (Maentwrog)",
        "coords": [-3.9895, 52.9465],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "Woodland waterfall on Afon Prysor in Vale of Ffestiniog. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / WATERFALL | MEIRIONNYDD",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Afon Prysor Cascade | Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil 60s before drinking.",
    },
    {
        "id": "RESUPPLY_WF_DOLGOCH",
        "name": "Dolgoch Falls (Tywyn / Talyllyn)",
        "coords": [-3.9815, 52.6175],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "Three-tier ravine waterfall near Dolgoch station in southern Meirionnydd. Filter or boil 60s.",
        "categoryLabel": "HYDROLOGY / WATERFALL | DYSYNNI",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Three-Tier Ravine Fall | Boil 60s",
        "operationalAction": "Filter or boil 60s before drinking; watch slippery gorge steps.",
    },
    {
        "id": "RESUPPLY_WF_PISTYLL_RHAEADR",
        "name": "Pistyll Rhaeadr (Llanrhaeadr-ym-Mochnant — Berwyn)",
        "coords": [-3.3792, 52.8552],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "240ft single-drop waterfall in the Berwyn Mountains on Afon Disgynfa. Filter or boil 60s.",
        "categoryLabel": "HYDROLOGY / WATERFALL | BERWYN",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "240ft Berwyn Cascade | Filter or Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil 60s before drinking.",
    },
    {
        "id": "RESUPPLY_WF_DEVILS_BRIDGE",
        "name": "Mynach Falls / Devil's Bridge (Pontarfynach)",
        "coords": [-3.8505, 52.3768],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "300ft stepped gorge waterfalls on Afon Mynach above the Rheidol valley. Filter or boil 60s.",
        "categoryLabel": "HYDROLOGY / WATERFALL | CEREDIGION",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Afon Mynach Gorge Falls | Boil 60s",
        "operationalAction": "Filter or boil 60s before drinking; steep gorge paths.",
    },
    {
        "id": "RESUPPLY_WF_HENRHYD",
        "name": "Henrhyd Falls (Coelbren — Bannau Brycheiniog)",
        "coords": [-3.6615, 51.7972],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "90ft waterfall on Nant Llech in the western Brecon Beacons. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / WATERFALL | BANNAU BRYCHEINIOG",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "90ft Nant Llech Fall | Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil 60s before drinking.",
    },
    {
        "id": "RESUPPLY_WF_SGWD_YR_EIRA",
        "name": "Sgwd yr Eira & Four Waterfalls (Ystradfellte)",
        "coords": [-3.5625, 51.7905],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "Afon Hepste & Mellte waterfall corridor in Waterfall Country. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / WATERFALL | YSTRADFELLTE",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Hepste & Mellte Cascades | Boil 60s",
        "operationalAction": "Filter or boil 60s before drinking; flash-flood risk in gorge during heavy rain.",
    },
    {
        "id": "RESUPPLY_WF_BLAEN_Y_GLYN",
        "name": "Blaen y Glyn Cascades (Talybont-on-Usk)",
        "coords": [-3.3620, 51.8495],
        "category": "resupply",
        "plainBadge": "WATERFALL",
        "plainSummary": "Series of upland waterfalls on Caerfanell above Talybont Reservoir. Filter or boil 60s.",
        "categoryLabel": "HYDROLOGY / WATERFALL | TALYBONT",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Caerfanell Cascades | Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil 60s before drinking.",
    },
    # --- VERIFIED WELSH HOSPITALS & MINOR INJURY UNITS (Medical & Trauma) ---
    {
        "id": "MEDICAL_HOSP_YSBYTY_GWYNEDD",
        "name": "Ysbyty Gwynedd (Bangor — Major A&E)",
        "coords": [-4.1605, 53.2088],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "NHS Wales acute district general hospital with 24/7 Emergency Department (A&E).",
        "categoryLabel": "NHS WALES HOSPITAL | BETSI CADWALADR",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Emergency Department (A&E)",
        "operationalAction": "Call 999 in life-threatening emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_YSBYTY_GLAN_CLWYD",
        "name": "Ysbyty Glan Clwyd (Bodelwyddan — Major A&E)",
        "coords": [-3.4935, 53.2712],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "NHS Wales acute hospital with 24/7 Emergency Department serving North-Central Wales.",
        "categoryLabel": "NHS WALES HOSPITAL | BETSI CADWALADR",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Emergency Department (A&E)",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care routing.",
    },
    {
        "id": "MEDICAL_HOSP_WREXHAM_MAELOR",
        "name": "Wrexham Maelor Hospital (Major A&E)",
        "coords": [-3.0112, 53.0472],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "NHS Wales acute hospital with 24/7 Emergency Department serving North-East Wales.",
        "categoryLabel": "NHS WALES HOSPITAL | BETSI CADWALADR",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Emergency Department (A&E)",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_YSBYTY_ALLTWEN",
        "name": "Ysbyty Alltwen (Tremadog / Porthmadog)",
        "coords": [-4.1425, 52.9368],
        "category": "medical",
        "plainBadge": "MEDICAL CLINIC",
        "plainSummary": "Community hospital & local care hub serving Dwyfor and western Eryri.",
        "categoryLabel": "NHS WALES COMMUNITY HOSPITAL | DWYFOR",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "Community Hospital | Call NHS 111 First",
        "operationalAction": "Contact NHS 111 before attending minor injury / community services.",
    },
    {
        "id": "MEDICAL_HOSP_DOLGELLAU",
        "name": "Dolgellau & Barmouth District Hospital",
        "coords": [-3.8825, 52.7425],
        "category": "medical",
        "plainBadge": "MEDICAL CLINIC",
        "plainSummary": "Community hospital serving southern Meirionnydd. Call NHS 111 for urgent access.",
        "categoryLabel": "NHS WALES COMMUNITY HOSPITAL | MEIRIONNYDD",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "Community Hospital | Call NHS 111 First",
        "operationalAction": "Call NHS 111 for urgent assessment or 999 in emergencies.",
    },
    {
        "id": "MEDICAL_HOSP_BRONGLAIS",
        "name": "Bronglais General Hospital (Aberystwyth — A&E)",
        "coords": [-4.0715, 52.4162],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "NHS Wales acute hospital with 24/7 Emergency Department serving Mid-Wales & Ceredigion.",
        "categoryLabel": "NHS WALES HOSPITAL | HYWEL DDA",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Mid-Wales Emergency Department (A&E)",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_GLANGWILI",
        "name": "Glangwili General Hospital (Carmarthen — A&E)",
        "coords": [-4.2875, 51.8665],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "NHS Wales acute general hospital with 24/7 Emergency Department in Carmarthen.",
        "categoryLabel": "NHS WALES HOSPITAL | HYWEL DDA",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Emergency Department (A&E)",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_WITHYBUSH",
        "name": "Withybush General Hospital (Haverfordwest — A&E)",
        "coords": [-4.9665, 51.8125],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "NHS Wales general hospital with 24/7 Emergency Department serving Pembrokeshire.",
        "categoryLabel": "NHS WALES HOSPITAL | HYWEL DDA",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Pembrokeshire Emergency Department",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_MORRISTON",
        "name": "Morriston Hospital (Swansea — Major Trauma & A&E)",
        "coords": [-3.9355, 51.6845],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "Major acute hospital & regional trauma centre with 24/7 Emergency Department.",
        "categoryLabel": "NHS WALES HOSPITAL | SWANSEA BAY",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Emergency & Major Trauma Centre",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_PRINCESS_OF_WALES",
        "name": "Princess of Wales Hospital (Bridgend — A&E)",
        "coords": [-3.5755, 51.5192],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "NHS Wales acute hospital with 24/7 Emergency Department serving Bridgend & valleys.",
        "categoryLabel": "NHS WALES HOSPITAL | CWM TAF MORGANNWG",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Emergency Department (A&E)",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_PRINCE_CHARLES",
        "name": "Prince Charles Hospital (Merthyr Tydfil — A&E)",
        "coords": [-3.3855, 51.7662],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "NHS Wales acute hospital with 24/7 Emergency Department serving Heads of the Valleys.",
        "categoryLabel": "NHS WALES HOSPITAL | CWM TAF MORGANNWG",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Emergency Department (A&E)",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_UHW_CARDIFF",
        "name": "University Hospital of Wales (Cardiff — Major Trauma & A&E)",
        "coords": [-3.1895, 51.5065],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "National tertiary hospital & Major Trauma Centre for South Wales with 24/7 A&E.",
        "categoryLabel": "NHS WALES HOSPITAL | CARDIFF & VALE",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Major Trauma & Emergency Department",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_HOSP_GRANGE_CWMBRAN",
        "name": "The Grange University Hospital (Cwmbran — Major A&E)",
        "coords": [-3.0215, 51.6352],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "Specialist & Critical Care Centre with 24/7 Emergency Department serving Gwent.",
        "categoryLabel": "NHS WALES HOSPITAL | ANEURIN BEVAN",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "24/7 Specialist & Critical Care A&E",
        "operationalAction": "Call 999 in emergencies or NHS 111 for urgent care guidance.",
    },
    # --- VERIFIED WELSH RAIL STATIONS (Travel section) ---
    {
        "id": "TRAVEL_RAIL_HOLYHEAD",
        "name": "Holyhead Rail & Ferry Interchange",
        "coords": [-4.6322, 53.3082],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Western terminus of the North Wales Coast Line adjacent to Holyhead ferry port.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | ANGLESEY",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "North Wales Coast Line Terminus",
        "operationalAction": "Verify Transport for Wales service status during severe coastal storms.",
    },
    {
        "id": "TRAVEL_RAIL_BANGOR",
        "name": "Bangor (Gwynedd) Rail Station",
        "coords": [-4.1355, 53.2232],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Principal North-West Wales mainline rail station serving Bangor and Eryri.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | GWYNEDD",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "North Wales Mainline Hub",
        "operationalAction": "Verify rail status and local bus/road connections before travel.",
    },
    {
        "id": "TRAVEL_RAIL_LLANDUDNO_JCT",
        "name": "Llandudno Junction Rail Interchange",
        "coords": [-3.8065, 53.2852],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Key interchange linking the North Wales Coast Line and the Conwy Valley Line to Blaenau Ffestiniog.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | CONWY",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Coast & Conwy Valley Rail Junction",
        "operationalAction": "Check Conwy Valley Line flood advisories during heavy rainfall.",
    },
    {
        "id": "TRAVEL_RAIL_BLAENAU_FFESTINIOG",
        "name": "Blaenau Ffestiniog Rail Station",
        "coords": [-3.9385, 52.9935],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Upland rail terminus linking the Conwy Valley Line and Ffestiniog narrow-gauge corridor.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | FFESTINIOG",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Conwy Valley Upland Terminus",
        "operationalAction": "Verify line status during winter weather or valley flood alerts.",
    },
    {
        "id": "TRAVEL_RAIL_PWLLHELI",
        "name": "Pwllheli Rail Station (Cambrian Coast Terminus)",
        "coords": [-4.4148, 52.8882],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Western terminus of the Cambrian Coast Line serving the Llŷn Peninsula.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | LLYN",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Cambrian Coast Line Terminus",
        "operationalAction": "Check coastal wave-overtopping advisories along Cambrian Coast Line in storms.",
    },
    {
        "id": "TRAVEL_RAIL_PORTHMADOG",
        "name": "Porthmadog Rail Station",
        "coords": [-4.1325, 52.9295],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Cambrian Coast Line rail station serving Porthmadog and southern Eryri.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | GWYNEDD",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Cambrian Coast Line Station",
        "operationalAction": "Verify rail status during high spring tides and coastal gales.",
    },
    {
        "id": "TRAVEL_RAIL_MACHYNLLETH",
        "name": "Machynlleth Rail Junction",
        "coords": [-3.8545, 52.5938],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Central Cambrian Line junction where services divide for Aberystwyth and Pwllheli.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | DYFI VALLEY",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Cambrian Mainline & Coast Junction",
        "operationalAction": "Watch River Dyfi floodplain advisories at A487 bridge during heavy rain.",
    },
    {
        "id": "TRAVEL_RAIL_ABERYSTWYTH",
        "name": "Aberystwyth Rail Station",
        "coords": [-4.0815, 52.4142],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Mid-Wales rail terminus linking Ceredigion with Machynlleth, Newtown, and Shrewsbury.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | CEREDIGION",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Mid-Wales Cambrian Terminus",
        "operationalAction": "Verify rail status before long-distance eastbound transit.",
    },
    {
        "id": "TRAVEL_RAIL_CARMARTHEN",
        "name": "Carmarthen Rail Station",
        "coords": [-4.3065, 51.8535],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Key South-West Wales rail junction serving Pembrokeshire and West Wales branches.",
        "categoryLabel": "TRANSPORT FOR WALES RAIL | CARMARTHEN",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "West Wales Rail Junction",
        "operationalAction": "Verify Tywi valley flood advisories during severe rainfall.",
    },
    {
        "id": "TRAVEL_RAIL_SWANSEA",
        "name": "Swansea High Street Rail Station",
        "coords": [-3.9412, 51.6252],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Major South-West Wales mainline rail terminus.",
        "categoryLabel": "TRANSPORT FOR WALES / GWR RAIL | SWANSEA",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "South Wales Mainline Hub",
        "operationalAction": "Check mainline status and local onward transit.",
    },
    {
        "id": "TRAVEL_RAIL_CARDIFF_CENTRAL",
        "name": "Cardiff Central Rail Station",
        "coords": [-3.1792, 51.4758],
        "category": "baseline",
        "plainBadge": "RAIL STATION",
        "plainSummary": "Primary national rail interchange connecting South Wales Mainline and Valleys lines.",
        "categoryLabel": "TRANSPORT FOR WALES / GWR RAIL | CARDIFF",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "National Rail Interchange",
        "operationalAction": "Verify mainline and Valleys network status during alerts.",
    },
    {
        "id": "BASELINE_LLYN_ABERDARON_HEAD",
        "name": "Aberdaron & Porth Meudwy Coastal Watch Hub",
        "coords": [-4.7775, 52.8045],
        "category": "baseline",
        "plainBadge": "MARITIME / COASTAL HUB",
        "plainSummary": "Western Llŷn peninsula harbour and Bardsey Sound coastal reference point.",
        "categoryLabel": "MARITIME & COASTAL INFRASTRUCTURE | WESTERN LLYN",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Bardsey Sound Tidal & Swell Reference",
        "operationalAction": "Check strong tidal streams in Bardsey Sound and swell before coastal movement.",
    },
    {
        "id": "HAZARDS_LLYN_BARDSEY_SOUND_STREAM",
        "name": "Bardsey Sound Strong Tidal Race & Overfalls",
        "coords": [-4.7820, 52.7780],
        "category": "hazards",
        "plainBadge": "FAST TIDE HAZARD",
        "plainSummary": "Strong tidal streams and rough overfalls between western Llŷn and Ynys Enlli.",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD | LLYN",
        "accentColor": "#FF3B30",
        "threatWeight": 7.8,
        "primaryMetric": "Strong Tidal Race | Wind-Over-Tide Hazard",
        "operationalAction": "Verify slack water and weather conditions; avoid in strong winds or rough seas.",
    },
    {
        "id": "BASELINE_LLYN_ABERSOCH_HARBOUR",
        "name": "Abersoch Harbour & Porth Ceiriad Approach",
        "coords": [-4.4965, 52.8255],
        "category": "baseline",
        "plainBadge": "MARITIME / COASTAL HUB",
        "plainSummary": "Southern Llŷn coastal harbour and anchorage reference in Cardigan Bay.",
        "categoryLabel": "MARITIME & COASTAL INFRASTRUCTURE | ABERSOCH",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Southern Llŷn Coastal Anchor & Harbour",
        "operationalAction": "Monitor onshore swell and tide state along southern Llŷn beaches and headlands.",
    },
    {
        "id": "BASELINE_LLYN_NEFYN_COAST",
        "name": "Nefyn & Porthdinllaen North Llŷn Coastal Point",
        "coords": [-4.5165, 52.9365],
        "category": "baseline",
        "plainBadge": "MARITIME / COASTAL HUB",
        "plainSummary": "North Llŷn coastal headland and lifeboat/harbour reference point.",
        "categoryLabel": "MARITIME & COASTAL INFRASTRUCTURE | NEFYN",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "North Llŷn Coast | Caernarfon Bay Approach",
        "operationalAction": "Check coastal wind and tide conditions before small-craft or headland transit.",
    },
    {
        "id": "RESUPPLY_BALA_LLYN_TEGID_SHORE",
        "name": "Llyn Tegid (Bala Lake) Hydrological & Shore Reference",
        "coords": [-3.6180, 52.8980],
        "category": "resupply",
        "plainBadge": "WATER RESERVOIR / TOWER",
        "plainSummary": "Largest natural lake in Wales; upper Dee flood-regulation & rural water reference. Filter or boil 60s.",
        "categoryLabel": "HYDROLOGY & WATER STORAGE | BALA",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upper Dee Regulation Basin | Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil 60s before drinking; watch shoreline/Dee levels.",
    },
    {
        "id": "HAZARDS_BALA_DEE_GAUGE",
        "name": "River Dee Flood Gauge (Bala / Llyn Tegid Outflow)",
        "coords": [-3.5915, 52.9095],
        "category": "hazards",
        "plainBadge": "RIVER FLOOD GAUGE",
        "plainSummary": "Monitors upper River Dee discharge and valley floodplain risk around Bala and Corwen.",
        "categoryLabel": "NRW RIVER TELEMETRY | UPPER DEE",
        "accentColor": "#FF3B30",
        "threatWeight": 5.2,
        "primaryMetric": "Upper Dee Basin | Flood & Valley Lane Watch",
        "operationalAction": "Avoid low-lying valley lanes along A494/A5 when river levels rise in heavy rain.",
    },
    {
        "id": "BASELINE_DINORWIG_QUARRY_TRAILHEAD",
        "name": "Dinorwig / Llyn Peris Quarry Footpath & Trailhead",
        "coords": [-4.1180, 53.1165],
        "category": "baseline",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "plainSummary": "Public footpath and former slate-quarry terrace access near Llyn Peris. Steep drops and loose slate.",
        "categoryLabel": "UPLAND FOOTPATH & QUARRY TERRAIN | DINORWIG",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Public Footpath | Steep Slate Benches & Drops",
        "operationalAction": "Stay on marked public rights of way; avoid unfenced quarry edges and loose slate slopes.",
    },
    {
        "id": "HAZARDS_DINORWIG_SLATE_CLIFF_DROP",
        "name": "Dinorwig Slate Terraces & Steep Quarry Drop Zone",
        "coords": [-4.1065, 53.1185],
        "category": "hazards",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "plainSummary": "Steep vertical/near-vertical former slate quarry benches, cliff drops, and wet-rock slip hazard.",
        "categoryLabel": "STEEP QUARRY DROP & TERRAIN HAZARD | DINORWIG",
        "accentColor": "#FF3B30",
        "threatWeight": 7.5,
        "primaryMetric": "Steep Quarry Cliff Drops | Loose Slate & Wet Rock",
        "operationalAction": "Do not approach quarry cliff edges or unstable spoil slopes; observe civil protection cordons.",
    },
    {
        "id": "HAZARDS_DINORWIG_LLYN_PERIS_TAILRACE",
        "name": "Llyn Peris Hydro Tailrace & Shoreline Hazard",
        "coords": [-4.1225, 53.1220],
        "category": "hazards",
        "plainBadge": "FLOOD CORRIDOR",
        "plainSummary": "Civil protection water-level and surge awareness point along Llyn Peris / Dinorwig corridor.",
        "categoryLabel": "CIVIL PROTECTION & HYDROLOGY BUFFER | DINORWIG",
        "accentColor": "#FF3B30",
        "threatWeight": 6.5,
        "primaryMetric": "Hydro Corridor | Rapid Level & Surge Awareness",
        "operationalAction": "Follow statutory site/safety notices and keep clear of restricted hydro/quarry zones.",
    },
    {
        "id": "BASELINE_LLYN_TY_COCH_SHELTER",
        "name": "Porthdinllaen & North Llŷn Storm Shelter Point",
        "coords": [-4.5655, 52.9440],
        "category": "baseline",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "plainSummary": "Coastal headland shelter reference on North Llŷn exposed to Irish Sea squalls.",
        "categoryLabel": "COASTAL / UPLAND SHELTER | NORTH LLYN",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Coastal Shelter Reference | North Llŷn",
        "operationalAction": "Use for emergency weather cover; carry warm/waterproof layers and offline maps.",
    },
    {
        "id": "RESUPPLY_LLYN_NEFYN_WELL",
        "name": "Nefyn & Morfa Nefyn Rural Water Reference",
        "coords": [-4.5110, 52.9310],
        "category": "resupply",
        "plainBadge": "DRINKING WATER TAP / WELL",
        "plainSummary": "Rural coastal settlement water reference in North Llŷn. Filter or boil 60s if supply is disrupted.",
        "categoryLabel": "POTABLE WATER POINT / WELL | LLYN",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Rural Water Reference | Boil 60s If Unverified",
        "operationalAction": "Filter with 0.1-micron filter or boil at a rolling boil for 60s.",
    },
    {
        "id": "RESUPPLY_LLYN_BOTWNNOG_SPRING",
        "name": "Botwnnog & Central Llŷn Upland Water Reference",
        "coords": [-4.5940, 52.8630],
        "category": "resupply",
        "plainBadge": "NATURAL WATER SPRING",
        "plainSummary": "Rural interior Llŷn water reference point. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / RURAL SPRING | CENTRAL LLYN",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Interior Llŷn Water Node | Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil at a rolling boil for 60s.",
    },
    {
        "id": "BASELINE_LLYN_ABERDARON_LIFEBOAT",
        "name": "Aberdaron Coastal Rescue & Lifeboat Reference",
        "coords": [-4.7760, 52.8055],
        "category": "baseline",
        "plainBadge": "RNLI LIFEBOAT STATION",
        "plainSummary": "Western Llŷn coastal rescue/maritime safety hub near Bardsey Sound.",
        "categoryLabel": "STATUTORY EMERGENCY HUB | ABERDARON",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Western Llŷn Rescue & Coastal Hub",
        "operationalAction": "Call 999 (Coastguard) in marine/coastal emergencies; check tide streams first.",
    },
    {
        "id": "RESUPPLY_HIRAETHOG_LLYN_ALWEN",
        "name": "Llyn Brenig / Alwen Upland Water Catchment",
        "coords": [-3.5320, 53.0820],
        "category": "resupply",
        "plainBadge": "WATER RESERVOIR / TOWER",
        "plainSummary": "Major North-East Wales upland reservoir and catchment across Hiraethog moorland.",
        "categoryLabel": "WATER INFRASTRUCTURE | HIRAETHOG",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upland Reservoir Catchment | Purify Before Use",
        "operationalAction": "Observe reservoir/estate safety rules; filter or boil any untreated water.",
    },
    {
        "id": "BASELINE_BERWYN_HIRNANT_SHELTER",
        "name": "Cwm Hirnant & South Berwyn Upland Refuge",
        "coords": [-3.4780, 52.8380],
        "category": "baseline",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "plainSummary": "Remote upland shelter reference in the Hirnant / Berwyn hills between Bala and Lake Vyrnwy.",
        "categoryLabel": "UPLAND SHELTER | SOUTH BERWYN",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Remote Upland Refuge | Cellular Shadow",
        "operationalAction": "Carry thermal sleeping gear, water filter, and offline maps.",
    },
    {
        "id": "RESUPPLY_BALA_ARENIG_SPRING",
        "name": "Arenig Fawr & Upper Tryweryn Headwater Spring",
        "coords": [-3.7320, 52.9220],
        "category": "resupply",
        "plainBadge": "NATURAL WATER SPRING",
        "plainSummary": "High upland spring/headwater reference west of Llyn Tegid. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / UPLAND HEADWATERS | ARENIG",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upland Headwater | Filter (0.1um) or Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil at a rolling boil for 60s.",
    },
    {
        "id": "BASELINE_BALA_FIRE_HUB",
        "name": "Bala Fire & Rural Rescue Hub (Penllyn)",
        "coords": [-3.5950, 52.9080],
        "category": "baseline",
        "plainBadge": "FIRE & RESCUE STATION",
        "plainSummary": "Rural fire and emergency response reference station serving Bala and Penllyn.",
        "categoryLabel": "STATUTORY EMERGENCY HUB | BALA",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Rural Emergency Response Hub | Call 999",
        "operationalAction": "Call 999 in emergencies.",
    },
    {
        "id": "RESUPPLY_MAWDDACH_COED_Y_BRENIN_SPRING",
        "name": "Coed y Brenin & Upper Mawddach Spring Point",
        "coords": [-3.8840, 52.7890],
        "category": "resupply",
        "plainBadge": "NATURAL WATER SPRING",
        "plainSummary": "Forest/upland spring point in Meirionnydd. Filter or boil 60s before drinking.",
        "categoryLabel": "HYDROLOGY / RURAL SPRING | MAWDDACH",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Woodland / Upland Spring | Boil 60s",
        "operationalAction": "Filter with 0.1-micron filter or boil at a rolling boil for 60s.",
    },
    {
        "id": "BASELINE_ELAN_CLAWDD_SHELTER",
        "name": "Elan Valley Upland Shelter & Trail Reference",
        "coords": [-3.6350, 52.2950],
        "category": "baseline",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "plainSummary": "Remote Mid-Wales upland shelter reference in the Elan / Cambrian hills.",
        "categoryLabel": "UPLAND SHELTER | ELAN VALLEY",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Remote Upland Refuge | Offline Maps Required",
        "operationalAction": "Carry thermal insulation, water filter, and offline navigation.",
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
    # =========================================================================
    # EXTREME THREAT: Flood & Hydro Corridors (NRW Flood Zone 3 / Corridors)
    # =========================================================================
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
        "id": "FLOOD_ZONE3_GLASLYN",
        "name": "Aberglaslyn & Lower Glaslyn Flood Zone 3",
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
        "coords": [[-3.5415, 52.4488], [-3.4380, 52.4820], [-3.3140, 52.5130], [-3.1450, 52.6620]],
        "buffer_m": 750.0,
        "category": "hazards",
        "categoryLabel": "FLOOD & HYDROLOGICAL CORRIDOR",
        "plainBadge": "FLOOD CORRIDOR",
        "accentColor": "#FF3B30",
        "threatWeight": 8.6,
        "plainSummary": "Mid-Wales Severn floodplain corridor susceptible to Pumlumon headwater surges.",
        "metric": "NRW Flood Zone 3 | Upper Severn",
        "action": "Monitor NRW river levels and use elevated valley routes.",
    },
    {
        "id": "FLOOD_ZONE3_TAFF_RHONDDA",
        "name": "Taff & Rhondda Confluence Flood Zone 3",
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
        "id": "FLOOD_ZONE3_DEE_BALA_CORWEN",
        "name": "Upper River Dee & Llyn Tegid Outflow Flood Zone 3",
        "geom_type": "line",
        "coords": [[-3.5915, 52.9095], [-3.4850, 52.9520], [-3.3720, 52.9780], [-3.1750, 52.9710]],
        "buffer_m": 640.0,
        "category": "hazards",
        "categoryLabel": "NRW FLOOD ZONE 3 POLYGON",
        "plainBadge": "FLOOD ZONE 3",
        "accentColor": "#FF3B30",
        "threatWeight": 8.7,
        "plainSummary": "Upper River Dee floodplain corridor from Bala through Corwen to Llangollen.",
        "metric": "NRW Flood Zone 3 | Upper Dee Basin",
        "action": "Use elevated A494/A5 diversions when floodplain lanes inundate.",
    },
    {
        "id": "FLOOD_CORRIDOR_DYFI_MACHYNLLETH",
        "name": "Lower Dyfi Valley & Machynlleth Bridge Floodplain",
        "geom_type": "line",
        "coords": [[-3.9520, 52.5580], [-3.8545, 52.5938], [-3.7420, 52.6380]],
        "buffer_m": 780.0,
        "category": "hazards",
        "categoryLabel": "FLOOD & HYDROLOGICAL CORRIDOR",
        "plainBadge": "FLOOD CORRIDOR",
        "accentColor": "#FF3B30",
        "threatWeight": 8.9,
        "plainSummary": "Estuarine and valley floodplain frequently closing the A487 Pont ar Dyfi crossing.",
        "metric": "NRW Flood Zone 3 | Dyfi Estuary & Valley",
        "action": "Check Pont ar Dyfi water levels before north-south A487 transit.",
    },
    {
        "id": "FLOOD_ZONE3_TYWI_CARMARTHEN",
        "name": "River Tywi Floodplain Corridor (Llandeilo - Carmarthen)",
        "geom_type": "line",
        "coords": [[-3.9920, 51.8820], [-4.1520, 51.8640], [-4.3065, 51.8535]],
        "buffer_m": 820.0,
        "category": "hazards",
        "categoryLabel": "NRW FLOOD ZONE 3 POLYGON",
        "plainBadge": "FLOOD ZONE 3",
        "accentColor": "#FF3B30",
        "threatWeight": 8.8,
        "plainSummary": "Broad alluvial valley floodplain along the lower River Tywi.",
        "metric": "NRW Flood Zone 3 | Lower Tywi Valley",
        "action": "Avoid low-lying valley lanes and minor bridges during heavy rainfall.",
    },
    {
        "id": "FLOOD_CORRIDOR_USK_BRECON_NEWPORT",
        "name": "River Usk Valley Flood Corridor (Brecon - Abergavenny - Usk)",
        "geom_type": "line",
        "coords": [[-3.3880, 51.9460], [-3.1420, 51.8580], [-3.0180, 51.8220], [-2.9050, 51.7020]],
        "buffer_m": 680.0,
        "category": "hazards",
        "categoryLabel": "FLOOD & HYDROLOGICAL CORRIDOR",
        "plainBadge": "FLOOD CORRIDOR",
        "accentColor": "#FF3B30",
        "threatWeight": 8.6,
        "plainSummary": "Rapid-response river corridor draining Bannau Brycheiniog and the Black Mountains.",
        "metric": "NRW Flood Zone 3 | Usk Catchment",
        "action": "Monitor NRW Usk river gauges and use elevated A40/A465 routes.",
    },

    # =========================================================================
    # EXTREME THREAT: Industrial & Civil Protection Buffers (COMAH & Nuclear)
    # =========================================================================
    {
        "id": "BUF_NUC_TRAWSFYNYDD",
        "name": "Trawsfynydd Nuclear Decommissioning Civil Protection Buffer",
        "geom_type": "point",
        "coords": [-3.9430, 52.9235],
        "buffer_m": 1600.0,
        "category": "hazards",
        "categoryLabel": "NUCLEAR CIVIL PROTECTION BUFFER",
        "plainBadge": "NUCLEAR FACILITY",
        "accentColor": "#FF3B30",
        "threatWeight": 8.8,
        "plainSummary": "Statutory civil protection awareness buffer around Trawsfynydd decommissioning site.",
        "metric": "Statutory Civil Protection Buffer | 1.6km",
        "action": "Observe statutory perimeter boundaries and official civil protection guidance.",
    },
    {
        "id": "BUF_NUC_WYLFA",
        "name": "Wylfa Coastal Nuclear Site Civil Protection Buffer",
        "geom_type": "point",
        "coords": [-4.4840, 53.4160],
        "buffer_m": 1600.0,
        "category": "hazards",
        "categoryLabel": "NUCLEAR CIVIL PROTECTION BUFFER",
        "plainBadge": "NUCLEAR FACILITY",
        "accentColor": "#FF3B30",
        "threatWeight": 8.8,
        "plainSummary": "North Anglesey coastal nuclear site civil protection awareness buffer.",
        "metric": "Statutory Civil Protection Buffer | 1.6km",
        "action": "Observe statutory site boundaries and official emergency advisories.",
    },
    {
        "id": "BUF_CHEM_MILFORD_HAVEN",
        "name": "Milford Haven Energy & COMAH Consultation Zone",
        "geom_type": "line",
        "coords": [[-5.0650, 51.7020], [-5.0195, 51.6895], [-4.9620, 51.6840]],
        "buffer_m": 1500.0,
        "category": "hazards",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "plainBadge": "CHEMICAL FACILITY",
        "accentColor": "#FF3B30",
        "threatWeight": 8.7,
        "plainSummary": "HSE COMAH major-hazard industrial safety zone around Milford Haven terminals.",
        "metric": "HSE COMAH Consultation Zone | 1.5km",
        "action": "Follow statutory shelter-in-place or evacuation guidance during industrial alerts.",
    },
    {
        "id": "BUF_CHEM_PORT_TALBOT_BAGLAN",
        "name": "Port Talbot & Baglan Bay COMAH Consultation Zone",
        "geom_type": "line",
        "coords": [[-3.8350, 51.6180], [-3.8165, 51.6085], [-3.7820, 51.5840]],
        "buffer_m": 1450.0,
        "category": "hazards",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "plainBadge": "CHEMICAL FACILITY",
        "accentColor": "#FF3B30",
        "threatWeight": 8.6,
        "plainSummary": "HSE COMAH industrial safety zone along the Port Talbot / Baglan coastal corridor.",
        "metric": "HSE COMAH Consultation Zone | 1.45km",
        "action": "Follow official emergency advisories and shelter/evacuation instructions if alerted.",
    },
    {
        "id": "BUF_CHEM_BARRY_DOCKS",
        "name": "Barry Docks Chemical & COMAH Consultation Zone",
        "geom_type": "point",
        "coords": [-3.2535, 51.3995],
        "buffer_m": 1200.0,
        "category": "hazards",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "plainBadge": "CHEMICAL FACILITY",
        "accentColor": "#FF3B30",
        "threatWeight": 8.5,
        "plainSummary": "HSE COMAH chemical/industrial safety buffer in Barry.",
        "metric": "HSE COMAH Consultation Zone | 1.2km",
        "action": "Follow official emergency instructions and shelter/evacuation guidance if alerted.",
    },
    {
        "id": "BUF_CHEM_DEESIDE_SHOTTON",
        "name": "Deeside & Shotton Industrial COMAH Buffer",
        "geom_type": "point",
        "coords": [-3.0420, 53.2180],
        "buffer_m": 1250.0,
        "category": "hazards",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "plainBadge": "CHEMICAL FACILITY",
        "accentColor": "#FF3B30",
        "threatWeight": 8.4,
        "plainSummary": "HSE COMAH industrial safety zone along the Dee Estuary corridor.",
        "metric": "HSE COMAH Consultation Zone | 1.25km",
        "action": "Follow statutory emergency advisories if alerted.",
    },

    # =========================================================================
    # EXTREME THREAT: Range & Restricted Danger Buffers (MoD)
    # =========================================================================
    {
        "id": "MOD_CASTLEMARTIN_RANGE",
        "name": "Castlemartin Firing Range Danger Area (Pembrokeshire)",
        "geom_type": "line",
        "coords": [[-5.0250, 51.6220], [-4.9720, 51.6120], [-4.9220, 51.6080]],
        "buffer_m": 1600.0,
        "category": "hazards",
        "categoryLabel": "MOD RESTRICTED DANGER AREA",
        "plainBadge": "HAZARD ICON",
        "accentColor": "#FF3B30",
        "threatWeight": 9.0,
        "plainSummary": "Statutory MoD live-firing danger area; coastal path & sea access strictly controlled when red flags fly.",
        "metric": "MoD Danger Area | Red Flag Closure",
        "action": "Obey red flags, sentry gates, and coastal/marine exclusion notices.",
    },
    {
        "id": "MOD_SENNYBRIDGE_EPYNT",
        "name": "Sennybridge Training Area (SENTA — Mynydd Epynt)",
        "geom_type": "line",
        "coords": [[-3.6450, 52.0420], [-3.5620, 52.0550], [-3.4850, 52.0480]],
        "buffer_m": 2200.0,
        "category": "hazards",
        "categoryLabel": "MOD RESTRICTED DANGER AREA",
        "plainBadge": "HAZARD ICON",
        "accentColor": "#FF3B30",
        "threatWeight": 8.8,
        "plainSummary": "Statutory military training and live-fire danger area across Mynydd Epynt.",
        "metric": "MoD Danger Area | Restricted Perimeter",
        "action": "Keep strictly to public rights of way / public highways; never touch unexploded ordnance.",
    },
    {
        "id": "MOD_PENDINE_RANGE",
        "name": "Pendine Sands Range Danger Area (Carmarthen Bay)",
        "geom_type": "line",
        "coords": [[-4.5420, 51.7380], [-4.4820, 51.7340], [-4.4250, 51.7280]],
        "buffer_m": 1350.0,
        "category": "hazards",
        "categoryLabel": "MOD RESTRICTED DANGER AREA",
        "plainBadge": "HAZARD ICON",
        "accentColor": "#FF3B30",
        "threatWeight": 8.7,
        "plainSummary": "Coastal range danger zone on Pendine Sands; beach access prohibited during active trials.",
        "metric": "MoD Coastal Range | Red Flag Restriction",
        "action": "Observe range warning signs, barriers, and tide/beach access restrictions.",
    },
    {
        "id": "MOD_ABERPORTH_CARDIGAN_BAY",
        "name": "Aberporth Coastal & Cardigan Bay Range Control Zone",
        "geom_type": "point",
        "coords": [-4.5520, 52.1380],
        "buffer_m": 1400.0,
        "category": "hazards",
        "categoryLabel": "MOD RESTRICTED DANGER AREA",
        "plainBadge": "HAZARD ICON",
        "accentColor": "#FF3B30",
        "threatWeight": 8.5,
        "plainSummary": "Aberporth range perimeter and Cardigan Bay sea/air danger area buffer.",
        "metric": "MoD Range Buffer | Ceredigion Coast",
        "action": "Obey perimeter fencing, coastal notices, and Cardigan Bay marine advisories.",
    },

    # =========================================================================
    # HIGH THREAT: Mountain Cliffs, Scree & Quarry Drops
    # =========================================================================
    {
        "id": "CRAG_DINORWIG_QUARRY_DROPS",
        "name": "Dinorwig Slate Benches & Footpath Cliff Exposure",
        "geom_type": "line",
        "coords": [[-4.1210, 53.1160], [-4.1110, 53.1175], [-4.1015, 53.1195]],
        "buffer_m": 280.0,
        "category": "hazards",
        "categoryLabel": "STEEP QUARRY DROP & TERRAIN HAZARD",
        "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
        "accentColor": "#F97316",
        "threatWeight": 7.8,
        "plainSummary": "Steep slate quarry drops, exposed footpath edges, and civil protection buffer around Dinorwig.",
        "metric": "Steep Slate Drops & Footpath Exposure | 280m Buffer",
        "action": "Stay on designated paths, keep clear of cliff edges/quarry drops, and obey statutory cordons.",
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
        "accentColor": "#F97316",
        "threatWeight": 8.8,
        "plainSummary": "Exposed narrow mountain ridge with steep drops and severe wind/ice exposure.",
        "metric": "High Exposure Ridge | Wind & Ice Hazard",
        "action": "Avoid exposed scrambling ridges in high winds, low cloud, or ice.",
    },
    {
        "id": "CRAG_TRYFAN_GLYDERAU",
        "name": "Tryfan North Ridge & Glyderau Crag Exposure Zone",
        "geom_type": "line",
        "coords": [[-3.9980, 53.1210], [-4.0010, 53.1120], [-4.0180, 53.1050]],
        "buffer_m": 360.0,
        "category": "hazards",
        "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
        "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
        "accentColor": "#F97316",
        "threatWeight": 8.7,
        "plainSummary": "Steep rocky scramble terrain and vertical crags above Ogwen Valley.",
        "metric": "Steep Scramble & Crag Terrain | Ogwen",
        "action": "Use non-scrambling descent routes in wet, icy, or low-visibility conditions.",
    },
    {
        "id": "CRAG_CADER_IDRIS_MINFFORDD",
        "name": "Cader Idris & Craig Cau Steep Escarpment Zone",
        "geom_type": "line",
        "coords": [[-3.9180, 52.6990], [-3.9040, 52.6960], [-3.8890, 52.6980]],
        "buffer_m": 380.0,
        "category": "hazards",
        "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
        "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
        "accentColor": "#F97316",
        "threatWeight": 8.3,
        "plainSummary": "Sheer glacial cwm cliffs and loose scree slopes on Cader Idris.",
        "metric": "Steep Glacial Cwm Cliffs | Meirionnydd",
        "action": "Keep well back from cwm edges in cloud or strong crosswinds.",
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
        "accentColor": "#F97316",
        "threatWeight": 8.4,
        "plainSummary": "Exposed escarpment subject to sudden whiteout, low cloud, and steep northern drops.",
        "metric": "Highland Ridge | Weather & Navigation Risk",
        "action": "Carry navigation gear and storm layers; descend early in deteriorating weather.",
    },
    {
        "id": "SLOPE_NANT_FFRANCON_SCREE",
        "name": "Nant Ffrancon & Carneddau Steep Scree / Rockfall Slope",
        "geom_type": "line",
        "coords": [[-4.0420, 53.1580], [-4.0280, 53.1420], [-4.0180, 53.1280]],
        "buffer_m": 340.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "ROCKFALL & ICE ROAD",
        "accentColor": "#FFB800",
        "threatWeight": 7.4,
        "plainSummary": "Steep glacial valley flanks prone to rockfall, scree slip, and winter ice along A5.",
        "metric": "Steep Scree & Rockfall Corridor | A5",
        "action": "Watch for rockfall/ice after freeze-thaw cycles or heavy rain.",
    },
    {
        "id": "SLOPE_RHONDDA_VALLEY_TIPS",
        "name": "Rhondda & Cynon Steep Valley Slope Instability Corridor",
        "geom_type": "line",
        "coords": [[-3.4920, 51.6680], [-3.4520, 51.6480], [-3.4120, 51.6220]],
        "buffer_m": 420.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "ROCKFALL & ICE ROAD",
        "accentColor": "#FFB800",
        "threatWeight": 7.5,
        "plainSummary": "Steep valley sides and legacy spoil slopes sensitive to intense rainfall saturation.",
        "metric": "Steep Valley Slope Corridor | South Wales",
        "action": "Heed local authority road/slope closures during prolonged heavy rainfall.",
    },

    # =========================================================================
    # HIGH THREAT: Coastal & Tidal Stream Zones
    # =========================================================================
    {
        "id": "TIDAL_ZONE_BARDSEY_LLYN",
        "name": "Bardsey Sound & Western Llŷn Tidal Stream Zone",
        "geom_type": "line",
        "coords": [[-4.7950, 52.7650], [-4.7750, 52.7900], [-4.7550, 52.8150]],
        "buffer_m": 1200.0,
        "category": "hazards",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "plainBadge": "FAST TIDE HAZARD",
        "accentColor": "#FB7185",
        "threatWeight": 7.8,
        "plainSummary": "Strong tidal streams and overfalls along western Llŷn approaches.",
        "metric": "Strong Tidal Streams | Coastal Exposure",
        "action": "Check tide tables, swell, and coastal wind conditions before transit.",
    },
    {
        "id": "TIDAL_ZONE_MENAI_SWELLIES",
        "name": "Menai Strait (The Swellies) Rapid Tidal Current Zone",
        "geom_type": "line",
        "coords": [[-4.1980, 53.2140], [-4.1620, 53.2210], [-4.1280, 53.2290]],
        "buffer_m": 550.0,
        "category": "hazards",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "plainBadge": "FAST TIDE HAZARD",
        "accentColor": "#FB7185",
        "threatWeight": 7.9,
        "plainSummary": "Narrow rocky channel with fierce tidal streams up to 8 knots and eddies.",
        "metric": "Up to 8kt Tidal Race | Menai Strait",
        "action": "Transit only near slack water with local pilotage knowledge.",
    },
    {
        "id": "TIDAL_ZONE_TRAETH_MAWR_BACH",
        "name": "Traeth Bach & Porthmadog Estuarine Quicksand / Fast Tide",
        "geom_type": "line",
        "coords": [[-4.1420, 52.9120], [-4.1120, 52.9180], [-4.0850, 52.9240]],
        "buffer_m": 850.0,
        "category": "hazards",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "plainBadge": "QUICKSAND & FAST TIDE",
        "accentColor": "#FB7185",
        "threatWeight": 8.1,
        "plainSummary": "Shifting estuarine sandbanks, soft mud/quicksand, and rapid incoming tide.",
        "metric": "Estuarine Flats | Fast Tide & Soft Sand",
        "action": "Never cross tidal estuary flats on foot; check tide tables.",
    },
    {
        "id": "TIDAL_ZONE_WORM_HEAD_GOWER",
        "name": "Worm's Head & Gower Tidal Causeway Zone",
        "geom_type": "point",
        "coords": [-4.3160, 51.5640],
        "buffer_m": 900.0,
        "category": "hazards",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "plainBadge": "FAST TIDE HAZARD",
        "accentColor": "#FB7185",
        "threatWeight": 8.0,
        "plainSummary": "Tidal causeway subject to rapid cut-off by rising tide.",
        "metric": "Tidal Cut-Off Hazard | 900m Zone",
        "action": "Check tide times well in advance and never cross on a rising tide.",
    },
    {
        "id": "TIDAL_ZONE_SULLY_ISLAND",
        "name": "Sully Island Tidal Causeway Cut-Off Zone (Vale of Glamorgan)",
        "geom_type": "point",
        "coords": [-3.1980, 51.3960],
        "buffer_m": 650.0,
        "category": "hazards",
        "categoryLabel": "TIDAL & COASTAL TERRAIN HAZARD",
        "plainBadge": "TIDE CUT-OFF CAUSEWAY",
        "accentColor": "#FB7185",
        "threatWeight": 7.9,
        "plainSummary": "Rapid Bristol Channel tide floods the rocky causeway with strong currents.",
        "metric": "Tide Cut-Off Causeway | Bristol Channel",
        "action": "Return well before high-water window; check Barry tide times.",
    },
    {
        "id": "SEA_ZONE_BRISTOL_CHANNEL",
        "name": "Bristol Channel Tidal & Shoal Corridor",
        "geom_type": "line",
        "coords": [[-3.4200, 51.3950], [-3.1710, 51.4020], [-2.9990, 51.4521]],
        "buffer_m": 1500.0,
        "category": "hazards",
        "categoryLabel": "SEA NAVIGATION & TIDAL HAZARD",
        "plainBadge": "SEA HAZARD",
        "accentColor": "#FB7185",
        "threatWeight": 7.2,
        "plainSummary": "High tidal range and strong currents across upper Bristol Channel waters.",
        "metric": "High Tidal Range | Marine & Coastal Zone",
        "action": "Verify tidal stream data and weather forecast before marine transit.",
    },
    {
        "id": "SEA_ZONE_RAMSEY_JACK_SOUND",
        "name": "Ramsey Sound & Jack Sound Tidal Race (Pembrokeshire)",
        "geom_type": "line",
        "coords": [[-5.3180, 51.8720], [-5.3080, 51.8520], [-5.2920, 51.8350]],
        "buffer_m": 950.0,
        "category": "hazards",
        "categoryLabel": "SEA NAVIGATION & TIDAL HAZARD",
        "plainBadge": "SEA HAZARD",
        "accentColor": "#FB7185",
        "threatWeight": 8.0,
        "plainSummary": "Violent tidal races, standing waves, and submerged rocks off St Davids peninsula.",
        "metric": "Strong Tidal Race | St Davids Coast",
        "action": "Consult Admiralty tidal stream atlas and coastguard notices before transit.",
    },

    # =========================================================================
    # HIGH THREAT: Airports, Airstrips & Helipads
    # =========================================================================
    {
        "id": "AIR_ZONE_CARDIFF_AIRPORT",
        "name": "Cardiff Airport (CWL) Flight & Perimeter Zone",
        "geom_type": "point",
        "coords": [-3.3433, 51.3967],
        "buffer_m": 1800.0,
        "category": "baseline",
        "categoryLabel": "AIRFIELD & HELIPAD ZONE",
        "plainBadge": "AIRPORT / AIRFIELD",
        "accentColor": "#EA580C",
        "threatWeight": 4.5,
        "plainSummary": "Controlled international airport flight restriction & perimeter zone.",
        "metric": "CAA Flight Restriction Zone | CWL",
        "action": "Observe statutory airspace/drone restrictions and perimeter access rules.",
    },
    {
        "id": "AIR_ZONE_RAF_VALLEY",
        "name": "Anglesey Airport / RAF Valley Flight & Perimeter Zone",
        "geom_type": "point",
        "coords": [-4.5353, 53.2481],
        "buffer_m": 1800.0,
        "category": "baseline",
        "categoryLabel": "AIRFIELD & HELIPAD ZONE",
        "plainBadge": "AIRPORT / AIRFIELD",
        "accentColor": "#EA580C",
        "threatWeight": 5.0,
        "plainSummary": "Active fast-jet & SAR airfield flight restriction zone on Anglesey.",
        "metric": "Active Airfield FRZ | Anglesey",
        "action": "Observe statutory flight restriction boundaries and perimeter signage.",
    },
    {
        "id": "AIR_ZONE_CAERNARFON_AIRPORT",
        "name": "Caernarfon Airport (Dinas Dinlle) Airfield Zone",
        "geom_type": "point",
        "coords": [-4.3375, 53.1014],
        "buffer_m": 1100.0,
        "category": "baseline",
        "categoryLabel": "AIRFIELD & HELIPAD ZONE",
        "plainBadge": "AIRPORT / AIRFIELD",
        "accentColor": "#EA580C",
        "threatWeight": 4.0,
        "plainSummary": "Coastal airfield & SAR helicopter operating hub at Dinas Dinlle.",
        "metric": "Coastal Airfield & SAR Base | Gwynedd",
        "action": "Keep clear of active runways and observe airfield safety notices.",
    },
    {
        "id": "AIR_ZONE_HAWARDEN_AIRPORT",
        "name": "Hawarden Airport (Chester / Flintshire) Airfield Zone",
        "geom_type": "point",
        "coords": [-2.9778, 53.1781],
        "buffer_m": 1400.0,
        "category": "baseline",
        "categoryLabel": "AIRFIELD & HELIPAD ZONE",
        "plainBadge": "AIRPORT / AIRFIELD",
        "accentColor": "#EA580C",
        "threatWeight": 4.2,
        "plainSummary": "Regional industrial airfield flight restriction zone in North-East Wales.",
        "metric": "Airfield FRZ | Flintshire",
        "action": "Observe statutory airspace and perimeter restrictions.",
    },

    # =========================================================================
    # HIGH THREAT: Bridge & Pass Pinch Corridors
    # =========================================================================
    {
        "id": "BRIDGE_DEFILE_MENAI_BRITANNIA",
        "name": "Menai Suspension & Britannia Bridge Crossing Defile",
        "geom_type": "line",
        "coords": [[-4.1820, 53.2140], [-4.1620, 53.2210]],
        "buffer_m": 550.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "accentColor": "#FFB800",
        "threatWeight": 6.5,
        "plainSummary": "Critical twin-bridge bottleneck linking Anglesey to mainland Gwynedd; vulnerable to storm gusts.",
        "metric": "Anglesey Crossing Bottleneck | Wind Closure Risk",
        "action": "Check Traffic Wales bridge wind restrictions during gales.",
    },
    {
        "id": "BRIDGE_DEFILE_SEVERN_M48_M4",
        "name": "Severn Estuary Bridge Crossing Defile (M4 / M48)",
        "geom_type": "line",
        "coords": [[-2.7120, 51.5880], [-2.6520, 51.6080]],
        "buffer_m": 750.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "accentColor": "#FFB800",
        "threatWeight": 6.5,
        "plainSummary": "Primary South-East Wales estuary bridge corridor; high-sided vehicle closures in severe gales.",
        "metric": "Estuary Bridge Bottleneck | High Wind Closures",
        "action": "Monitor M4/M48 wind restrictions and diversion advisories.",
    },
    {
        "id": "BRIDGE_DEFILE_CLEDDW_PEMBROKE",
        "name": "Cleddau Bridge Crossing Defile (Neyland - Pembroke Dock)",
        "geom_type": "line",
        "coords": [[-4.9420, 51.7060], [-4.9360, 51.6940]],
        "buffer_m": 480.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "accentColor": "#FFB800",
        "threatWeight": 6.0,
        "plainSummary": "High-level estuary bridge prone to high-wind closures requiring long A4076/A40 diversion.",
        "metric": "Milford Haven Bridge Defile | Gale Closure Risk",
        "action": "Verify bridge status in strong coastal winds.",
    },
    {
        "id": "PASS_CORRIDOR_ABERGWESYN",
        "name": "Abergwesyn Pass & Upper Tywi Highland Corridor",
        "geom_type": "line",
        "coords": [[-3.7650, 52.1650], [-3.7150, 52.1420], [-3.6620, 52.1260], [-3.6100, 52.1150]],
        "buffer_m": 1200.0,
        "category": "hazards",
        "categoryLabel": "RURAL MOUNTAIN PASS | CENTRAL WALES",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "accentColor": "#FFB800",
        "threatWeight": 5.5,
        "plainSummary": "Highland single-track pass corridor exposed to steep gradients, ice, and weather shifts.",
        "metric": "Highland Pass Corridor | Central Wales",
        "action": "Check weather and road status before crossing.",
    },
    {
        "id": "PASS_CORRIDOR_LLANBERIS_COL",
        "name": "Llanberis Pass & Highland Road Pinch Corridor",
        "geom_type": "line",
        "coords": [[-4.0650, 53.0950], [-4.0345, 53.0845], [-4.0050, 53.0740]],
        "buffer_m": 750.0,
        "category": "hazards",
        "categoryLabel": "HIGHLAND ROAD PINCH POINT",
        "plainBadge": "EXPOSED MOUNTAIN PASS",
        "accentColor": "#FFB800",
        "threatWeight": 5.2,
        "plainSummary": "Narrow mountain pass corridor with steep slopes and seasonal weather pinch points.",
        "metric": "Highland Pinch Corridor | Eryri",
        "action": "Watch for narrow road sections, rock/ice, and weather changes.",
    },
    {
        "id": "PASS_CORRIDOR_CRIMEA_A470",
        "name": "Crimea Pass (Bwlch y Gorddinan — A470) Highland Corridor",
        "geom_type": "line",
        "coords": [[-3.9220, 53.0180], [-3.9080, 53.0350], [-3.8820, 53.0520]],
        "buffer_m": 680.0,
        "category": "hazards",
        "categoryLabel": "HIGHLAND ROAD PINCH POINT",
        "plainBadge": "SNOW & WHITEOUT PASS",
        "accentColor": "#FFB800",
        "threatWeight": 5.6,
        "plainSummary": "High A470 trunk pass between Blaenau Ffestiniog and Dolwyddelan prone to snow and fog.",
        "metric": "A470 Highland Pass | Snow & Whiteout Risk",
        "action": "Check Traffic Wales winter road conditions before transit.",
    },
    {
        "id": "PASS_CORRIDOR_BWLCH_OERDDRWS",
        "name": "Bwlch Oerddrws (A470 Dinas Mawddwy - Dolgellau) Pass",
        "geom_type": "line",
        "coords": [[-3.7650, 52.7320], [-3.7420, 52.7240], [-3.7150, 52.7180]],
        "buffer_m": 650.0,
        "category": "hazards",
        "categoryLabel": "HIGHLAND ROAD PINCH POINT",
        "plainBadge": "STEEP HAIRPIN PASS",
        "accentColor": "#FFB800",
        "threatWeight": 5.4,
        "plainSummary": "Steep exposed trunk pass linking Meirionnydd and Dyfi valleys.",
        "metric": "A470 Steep Pass | Gradient & Ice Hazard",
        "action": "Use low gear on descent and avoid in severe ice/snow.",
    },

    # =========================================================================
    # HIGH THREAT: 50 Hz High-Voltage EMF & Grid Corridors
    # =========================================================================
    {
        "id": "EMF_PENTIR_TRAWSFYNYDD_400KV",
        "name": "Pentir — Trawsfynydd 400kV Overhead Transmission Corridor",
        "geom_type": "line",
        "coords": [[-4.1620, 53.1850], [-4.0650, 53.0820], [-3.9430, 52.9235]],
        "buffer_m": 320.0,
        "category": "grid_down",
        "categoryLabel": "HIGH-VOLTAGE EMF BUFFER",
        "plainBadge": "POWER GRID NODE",
        "accentColor": "#FFB800",
        "threatWeight": 3.5,
        "plainSummary": "400kV transmission corridor; causes magnetic compass deflection and RF/VHF noise nearby.",
        "metric": "400kV Grid Line | Compass & RF Interference",
        "action": "Take magnetic compass bearings well away from overhead pylons and substations.",
    },
    {
        "id": "EMF_PEMBROKE_SWANSEA_400KV",
        "name": "Pembroke — Swansea North 400kV Transmission Corridor",
        "geom_type": "line",
        "coords": [[-4.9960, 51.6820], [-4.4820, 51.7450], [-3.9520, 51.6920]],
        "buffer_m": 350.0,
        "category": "grid_down",
        "categoryLabel": "HIGH-VOLTAGE EMF BUFFER",
        "plainBadge": "POWER GRID NODE",
        "accentColor": "#FFB800",
        "threatWeight": 3.5,
        "plainSummary": "South-West Wales high-voltage transmission corridor; localized EMF/compass distortion.",
        "metric": "400kV Grid Line | South-West Wales",
        "action": "Offset magnetic navigation checks clear of overhead conductors.",
    },

    # =========================================================================
    # MODERATE THREAT: Cellular Dead Zones, RF & Radon
    # =========================================================================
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
        "id": "SIG_DEAD_RHINOGYDD_CORE",
        "name": "Rhinogydd & Cwm Bychan Cellular Dead Zone",
        "geom_type": "line",
        "coords": [[-4.0350, 52.8650], [-3.9950, 52.8420], [-3.9620, 52.8150]],
        "buffer_m": 1650.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.6,
        "plainSummary": "Rugged Meirionnydd upland massif with deep terrain screening and no reliable mobile signal.",
        "metric": "Upland Signal Shadow | Rhinogydd",
        "action": "Carry offline maps, compass, and whistle/emergency shelter.",
    },
    {
        "id": "SIG_DEAD_BLACK_MOUNTAINS_VALLEYS",
        "name": "Llanthony & Grwyne Fawr Cellular Dead Zone",
        "geom_type": "line",
        "coords": [[-3.1120, 51.9680], [-3.0820, 51.9420], [-3.0480, 51.9120]],
        "buffer_m": 1350.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.4,
        "plainSummary": "Steep enclosed valleys in the Black Mountains with persistent cellular blackout.",
        "metric": "Enclosed Valley Dead Zone | Black Mountains",
        "action": "Use offline routing and pre-downloaded map tiles.",
    },
    {
        "id": "RF_FOOTPRINT_LLANDDONA_ANGLESEY",
        "name": "Llanddona High-Power Broadcast Transmitter Footprint",
        "geom_type": "point",
        "coords": [-4.1180, 53.2960],
        "buffer_m": 1100.0,
        "category": "grid_down",
        "categoryLabel": "RF TRANSMITTER FOOTPRINT",
        "plainBadge": "MAJOR TELECOM TOWER",
        "accentColor": "#FFB800",
        "threatWeight": 2.2,
        "plainSummary": "High-power regional broadcast mast; can overload nearby handheld VHF/UHF receivers.",
        "metric": "High-Power Broadcast Site | Receiver Desense",
        "action": "Expect front-end receiver overload on handheld radios within 1 km.",
    },
    {
        "id": "RF_FOOTPRINT_WENVOE_VALE",
        "name": "Wenvoe High-Power Broadcast Transmitter Footprint",
        "geom_type": "point",
        "coords": [-3.2830, 51.4590],
        "buffer_m": 1200.0,
        "category": "grid_down",
        "categoryLabel": "RF TRANSMITTER FOOTPRINT",
        "plainBadge": "MAJOR TELECOM TOWER",
        "accentColor": "#FFB800",
        "threatWeight": 2.2,
        "plainSummary": "Main South Wales broadcast transmitter site; high ambient RF field strength.",
        "metric": "High-Power Broadcast Site | Vale of Glamorgan",
        "action": "Expect strong RF field and potential handheld scanner/radio desense nearby.",
    },
    {
        "id": "RADON_HALKYN_CLWYDIAN_BELT",
        "name": "Halkyn Mountain & Clwydian Limestone Radon Action Zone",
        "geom_type": "line",
        "coords": [[-3.2350, 53.2350], [-3.1850, 53.2050], [-3.1420, 53.1750]],
        "buffer_m": 1600.0,
        "category": "hazards",
        "categoryLabel": "RADON GAS ACTION ZONE",
        "plainBadge": "HAZARD ICON",
        "accentColor": "#FF3B30",
        "threatWeight": 3.2,
        "plainSummary": "UKHSA elevated radon potential across mineralized Carboniferous limestone.",
        "metric": "UKHSA Radon Action Area | Limestone Belt",
        "action": "Ensure continuous ventilation if sheltering in basements, caves, or enclosed stone structures.",
    },
    {
        "id": "RADON_SOUTH_PEMBROKE_LIMESTONE",
        "name": "South Pembrokeshire Limestone Radon Action Zone",
        "geom_type": "line",
        "coords": [[-4.9650, 51.6620], [-4.8420, 51.6580], [-4.7250, 51.6680]],
        "buffer_m": 1700.0,
        "category": "hazards",
        "categoryLabel": "RADON GAS ACTION ZONE",
        "plainBadge": "HAZARD ICON",
        "accentColor": "#FF3B30",
        "threatWeight": 3.2,
        "plainSummary": "UKHSA elevated radon potential zone across southern Pembrokeshire.",
        "metric": "UKHSA Radon Action Area | Pembrokeshire",
        "action": "Ventilate enclosed below-ground shelters and basements.",
    },

    # =========================================================================
    # INFO LAYERS: Clean Water Aquifers, Foraging, CROW Access, Population & Traffic
    # =========================================================================
    {
        "id": "INFO_AQUIFER_CAMBRIAN_UPLAND",
        "name": "Cambrian & Pumlumon Upland Water Catchment Zone",
        "geom_type": "point",
        "coords": [-3.7240, 52.4690],
        "buffer_m": 4500.0,
        "category": "resupply",
        "categoryLabel": "GROUNDWATER AQUIFER & CATCHMENT",
        "plainBadge": "NATURAL WATER SPRING",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "plainSummary": "Upland water catchment & groundwater reference zone. Filter or boil 60s before use.",
        "metric": "Upland Catchment Zone | Boil 60s",
        "action": "Filter with 0.1-micron filter or boil at a rolling boil for 60s.",
    },
    {
        "id": "INFO_AQUIFER_CLWYD_VALE_SANDSTONE",
        "name": "Vale of Clwyd Permo-Triassic Principal Sandstone Aquifer",
        "geom_type": "line",
        "coords": [[-3.4650, 53.2650], [-3.4120, 53.1850], [-3.3450, 53.1050]],
        "buffer_m": 2600.0,
        "category": "resupply",
        "categoryLabel": "BGS CLEAN WATER AQUIFER",
        "plainBadge": "NATURAL WATER SPRING",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "plainSummary": "Major BGS sandstone groundwater aquifer with high spring and borehole yield.",
        "metric": "BGS Principal Aquifer | Vale of Clwyd",
        "action": "Filter or boil 60s before drinking untreated spring/borehole water.",
    },
    {
        "id": "INFO_AQUIFER_BRECON_OLD_RED_SANDSTONE",
        "name": "Bannau Brycheiniog Old Red Sandstone Spring Aquifer",
        "geom_type": "line",
        "coords": [[-3.6200, 51.8450], [-3.4350, 51.8650], [-3.2250, 51.8550]],
        "buffer_m": 3200.0,
        "category": "resupply",
        "categoryLabel": "BGS CLEAN WATER AQUIFER",
        "plainBadge": "NATURAL WATER SPRING",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "plainSummary": "Fractured Old Red Sandstone aquifer feeding perennial upland springs and cascades.",
        "metric": "BGS Secondary/Spring Aquifer | Beacons",
        "action": "Filter with 0.1-micron filter or boil 60s before drinking.",
    },
    {
        "id": "INFO_FORAGING_PERMISSIBLE_ZONES",
        "name": "Rural Woodland & Hedgerow Foraging Reference (Meirionnydd)",
        "geom_type": "point",
        "coords": [-3.8840, 52.7890],
        "buffer_m": 3500.0,
        "category": "resupply",
        "categoryLabel": "FORAGING REFERENCE ZONE",
        "plainBadge": "NATURAL WATER SPRING",
        "accentColor": "#34D399",
        "threatWeight": 0.0,
        "plainSummary": "Foraging reference under Theft Act 1968 (personal use) & WCA 1981. No uprooting; wild fungi excluded.",
        "metric": "UK Foraging Rules | No Uprooting / No Wild Fungi",
        "action": "Pick only for personal use where lawful; never uproot plants and avoid wild fungi.",
    },
    {
        "id": "INFO_FORAGING_WYE_MONMOUTH_HEDGEROWS",
        "name": "Lower Wye & Monmouthshire Hedgerow Foraging Biome",
        "geom_type": "line",
        "coords": [[-2.7420, 51.8150], [-2.7150, 51.7450], [-2.6850, 51.6750]],
        "buffer_m": 2400.0,
        "category": "resupply",
        "categoryLabel": "SUBSISTENCE FORAGING BIOME",
        "plainBadge": "NATURAL WATER SPRING",
        "accentColor": "#34D399",
        "threatWeight": 0.0,
        "plainSummary": "Public-path hedgerow fruit/foliage reference (Theft Act 1968 personal use). Wild fungi excluded.",
        "metric": "Public Path Hedgerow Biome | No Wild Fungi",
        "action": "Respect private land and SSSIs; never uproot plants and strictly avoid wild fungi.",
    },
    {
        "id": "INFO_FORAGING_SSSI_NO_PICK_NEWBOROUGH",
        "name": "Newborough Warren & Ynys Llanddwyn SSSI (No Foraging)",
        "geom_type": "point",
        "coords": [-4.3820, 53.1450],
        "buffer_m": 1600.0,
        "category": "resupply",
        "categoryLabel": "SSSI PROTECTED ZONE (NO FORAGING)",
        "plainBadge": "NATURAL WATER SPRING",
        "accentColor": "#34D399",
        "threatWeight": 0.0,
        "plainSummary": "Statutory Site of Special Scientific Interest (Wildlife & Countryside Act 1981) — do not pick or disturb flora.",
        "metric": "Statutory SSSI | No Foraging Permitted",
        "action": "Stay on marked paths and do not pick, cut, or uproot any vegetation.",
    },
    {
        "id": "INFO_CROW_ACCESS_ERYRI_NORTH",
        "name": "CROW Open Access Mountain Land — Carneddau & Glyderau",
        "geom_type": "line",
        "coords": [[-4.0350, 53.1750], [-3.9650, 53.1620], [-3.9150, 53.1350]],
        "buffer_m": 3800.0,
        "category": "baseline",
        "categoryLabel": "CROW OPEN ACCESS LAND",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "accentColor": "#A3E635",
        "threatWeight": 0.0,
        "plainSummary": "Countryside and Rights of Way Act 2000 open access mountain terrain.",
        "metric": "CRoW Act 2000 Open Access | Northern Eryri",
        "action": "Observe seasonal access restrictions, livestock/ground-nesting rules, and fire bans.",
    },
    {
        "id": "INFO_CROW_ACCESS_ERYRI_SOUTH",
        "name": "CROW Open Access Moorland & Mountain — Aran & Berwyn",
        "geom_type": "point",
        "coords": [-3.6790, 52.7855],
        "buffer_m": 4200.0,
        "category": "baseline",
        "categoryLabel": "CROW OPEN ACCESS LAND",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "accentColor": "#A3E635",
        "threatWeight": 0.0,
        "plainSummary": "Open access upland reference area. Observe statutory access restrictions, dogs/livestock & fire rules.",
        "metric": "CRoW Act 2000 Open Access | Upland Terrain",
        "action": "Follow open-access guidance, respect livestock/nesting areas, and carry offline maps.",
    },
    {
        "id": "INFO_CROW_ACCESS_BLACK_MOUNTAINS",
        "name": "CROW Open Access Upland — Black Mountains & Fforest Fawr",
        "geom_type": "line",
        "coords": [[-3.5620, 51.8620], [-3.3850, 51.8750], [-3.1420, 51.9350]],
        "buffer_m": 3600.0,
        "category": "baseline",
        "categoryLabel": "CROW OPEN ACCESS LAND",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "accentColor": "#A3E635",
        "threatWeight": 0.0,
        "plainSummary": "CRoW Act 2000 open access moorland across Bannau Brycheiniog National Park.",
        "metric": "CRoW Act 2000 Open Access | South Wales Uplands",
        "action": "Follow Countryside Code, keep dogs under close control near livestock, and carry offline maps.",
    },
    {
        "id": "INFO_POPULATION_NORTH_WALES_COAST",
        "name": "North Wales Coastal Settlement & Services Corridor",
        "geom_type": "line",
        "coords": [[-4.1355, 53.2232], [-3.8065, 53.2852], [-3.4935, 53.2712], [-3.0112, 53.0472]],
        "buffer_m": 2800.0,
        "category": "baseline",
        "categoryLabel": "POPULATION DENSITY & SETTLEMENT ZONE",
        "plainBadge": "MARITIME / COASTAL HUB",
        "accentColor": "#8B9BFF",
        "threatWeight": 0.0,
        "plainSummary": "Higher-density town/corridor reference for services, medical hubs, and fuel/food resupply.",
        "metric": "Settlement & Services Corridor | North Wales",
        "action": "Use town/corridor hubs for fuel, medical, and provisioning reference.",
    },
    {
        "id": "INFO_POPULATION_SOUTH_WALES_M4_VALLEYS",
        "name": "South Wales Urban & Valleys Population Belt (Swansea - Cardiff - Newport)",
        "geom_type": "line",
        "coords": [[-3.9412, 51.6252], [-3.5755, 51.5192], [-3.1792, 51.4758], [-2.9980, 51.5880]],
        "buffer_m": 3600.0,
        "category": "baseline",
        "categoryLabel": "POPULATION DENSITY & SETTLEMENT ZONE",
        "plainBadge": "MARITIME / COASTAL HUB",
        "accentColor": "#8B9BFF",
        "threatWeight": 0.0,
        "plainSummary": "Primary South Wales population & civil infrastructure belt.",
        "metric": "High-Density Settlement Belt | South Wales",
        "action": "Expect high road demand during evacuations; identify secondary valley exits.",
    },
    {
        "id": "INFO_TRAFFIC_A55_A470_CORRIDOR",
        "name": "Primary Trunk Road Traffic Corridor (A55 / A470 Spine)",
        "geom_type": "line",
        "coords": [[-4.6322, 53.3082], [-3.8065, 53.2852], [-3.7960, 53.1385], [-3.5415, 52.4488], [-3.4520, 51.8835]],
        "buffer_m": 1400.0,
        "category": "baseline",
        "categoryLabel": "ROAD TRAFFIC & CORRIDOR LOAD ZONE",
        "plainBadge": "PETROL STATION",
        "accentColor": "#F59E0B",
        "threatWeight": 0.0,
        "plainSummary": "Major east-west and north-south trunk road corridor carrying higher traffic volumes.",
        "metric": "Trunk Traffic Corridor | Check Traffic Wales",
        "action": "Check Traffic Wales advisories and allow contingency fuel/time on trunk routes.",
    },
    {
        "id": "INFO_TRAFFIC_M4_A465_SOUTH_CORRIDOR",
        "name": "South Wales M4 & A465 Heads of the Valleys Traffic Corridor",
        "geom_type": "line",
        "coords": [[-4.3065, 51.8535], [-3.9355, 51.6845], [-3.3855, 51.7662], [-3.0215, 51.6352], [-2.7120, 51.5880]],
        "buffer_m": 1600.0,
        "category": "baseline",
        "categoryLabel": "ROAD TRAFFIC & CORRIDOR LOAD ZONE",
        "plainBadge": "PETROL STATION",
        "accentColor": "#F59E0B",
        "threatWeight": 0.0,
        "plainSummary": "High-volume South Wales motorway and trunk corridor.",
        "metric": "M4 / A465 Strategic Corridor | High Load",
        "action": "Monitor Traffic Wales incident feeds and plan A-road bypass alternatives.",
    },

    {
        "id": "INFO_WATER_POLLUTION_CONWY_ESTUARY",
        "name": "Conwy Estuary & Catchment Water Quality / Discharge Watch",
        "geom_type": "line",
        "coords": [[-3.8450, 53.2850], [-3.8220, 53.2350], [-3.7960, 53.1385]],
        "buffer_m": 1100.0,
        "category": "hazards",
        "categoryLabel": "WATER POLLUTION & DISCHARGE ZONE",
        "plainBadge": "SEWAGE WORKS",
        "accentColor": "#8B5A2B",
        "threatWeight": 5.5,
        "plainSummary": "Water-quality & discharge awareness corridor. Filter (0.1um) and boil 60s; avoid drawing near outfalls.",
        "metric": "Water Quality Watch | Filter + Boil 60s",
        "action": "Do not drink untreated water near discharge/runoff zones; filter and boil 60s.",
    },
    {
        "id": "INFO_WATER_POLLUTION_TAFF_CARDIFF",
        "name": "Lower Taff & Cardiff Bay Water Quality / Runoff Watch",
        "geom_type": "line",
        "coords": [[-3.3388, 51.6012], [-3.2450, 51.5250], [-3.1750, 51.4620]],
        "buffer_m": 1200.0,
        "category": "hazards",
        "categoryLabel": "WATER POLLUTION & DISCHARGE ZONE",
        "plainBadge": "SEWAGE WORKS",
        "accentColor": "#8B5A2B",
        "threatWeight": 5.8,
        "plainSummary": "Urban/estuarine runoff & water-quality watch zone. Treat all surface water before use.",
        "metric": "Estuarine Runoff Watch | Treat All Water",
        "action": "Avoid untreated surface water; use verified potable supply or filter + boil 60s.",
    },
    {
        "id": "INFO_STATIC_CENSUS_GWYNEDD_POWYS",
        "name": "Static Census & Settlement Baseline — North & Mid Wales",
        "geom_type": "point",
        "coords": [-3.8545, 52.5938],
        "buffer_m": 6500.0,
        "category": "baseline",
        "categoryLabel": "STATIC CENSUS & SETTLEMENT BASELINE",
        "plainBadge": "MARITIME / COASTAL HUB",
        "accentColor": "#A78BFA",
        "threatWeight": 0.0,
        "primaryMetric": "100% Offline Static Census / Settlement Baseline",
        "operationalAction": "Static baseline reference only; no live device tracking or location pinging.",
    },
    {
        "id": "INFO_PUBLIC_TRAFFIC_CORRIDOR_A40_A48",
        "name": "Public Traffic & Transport Feed Corridor — South & West Wales",
        "geom_type": "line",
        "coords": [[-4.9665, 51.8125], [-4.3065, 51.8535], [-3.9412, 51.6252], [-3.1792, 51.4758]],
        "buffer_m": 1350.0,
        "category": "baseline",
        "categoryLabel": "PUBLIC TRAFFIC & TRANSPORT CORRIDOR",
        "plainBadge": "RAIL STATION",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Scheduled Public Road / Rail / Port Feed Corridor",
        "operationalAction": "Verify official Traffic Wales / Transport for Wales / port bulletins before transit.",
    },
]

VERIFIED_ACCIDENT_AND_CCTV_NODES: List[Dict[str, Any]] = [
    # --- Accident Blackspots (`ROAD COLLISION / BOTTLENECK`) across key Welsh corridors ---
    {
        "id": "BLACKSPOT_A55_LLANFAIRFECHAN_PENMAEN",
        "name": "A55 Penmaenmawr & Llanfairfechan Coastal Pinch",
        "coords": [-3.9480, 53.2620],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "High-speed coastal trunk corridor with crosswind exposure, merge pinch points, and incident queues.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | A55",
        "accentColor": "#F59E0B",
        "threatWeight": 6.4,
        "primaryMetric": "A55 North Wales Trunk | Merge & Crosswind Pinch",
        "operationalAction": "Allow extra braking distance in crosswinds/rain and watch for queued traffic.",
    },
    {
        "id": "BLACKSPOT_A55_CONWY_TUNNEL_APPROACH",
        "name": "A55 Conwy Tunnel & Junction Bottleneck",
        "coords": [-3.8280, 53.2880],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Sub-aqueous tunnel approach and coastal junction prone to sudden stop-start congestion and collisions.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | A55",
        "accentColor": "#F59E0B",
        "threatWeight": 6.6,
        "primaryMetric": "A55 Tunnel Approach | Queue & Incident Zone",
        "operationalAction": "Obey overhead lane signals and maintain safe spacing entering tunnel portals.",
    },
    {
        "id": "BLACKSPOT_A470_BETWS_Y_COED_CORRIDOR",
        "name": "A470 Waterloo Bridge & Betws-y-Coed Junction",
        "coords": [-3.8015, 53.0925],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Narrow single-carriageway junction and bridge pinch point in the Conwy/Llugwy valley.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | A470",
        "accentColor": "#F59E0B",
        "threatWeight": 6.0,
        "primaryMetric": "A470 / A5 Junction | Single-Carriageway Pinch",
        "operationalAction": "Watch for turning vehicles, pedestrians, and wet road surfaces.",
    },
    {
        "id": "BLACKSPOT_A4086_LLANBERIS_PASS_HAIRPINS",
        "name": "A4086 Llanberis Pass & Pen-y-Pass Corridor",
        "coords": [-4.0345, 53.0845],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Steep mountain road with tight bends, narrow width, and frequent seasonal congestion/incidents.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | ERYRI",
        "accentColor": "#F59E0B",
        "threatWeight": 6.5,
        "primaryMetric": "A4086 Mountain Pass | Steep Gradient & Bends",
        "operationalAction": "Use low gear on descents and watch for oncoming traffic on narrow bends.",
    },
    {
        "id": "BLACKSPOT_A487_MINFFORDD_PONT_BRIWT",
        "name": "A487 Minffordd / Penrhyndeudraeth Junction",
        "coords": [-4.0840, 52.9310],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Busy trunk junction linking Porthmadog, Harlech, and Ffestiniog corridors.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | A487",
        "accentColor": "#F59E0B",
        "threatWeight": 5.8,
        "primaryMetric": "A487 Trunk Junction | Turning Traffic Risk",
        "operationalAction": "Anticipate turning traffic and seasonal queues around estuary crossings.",
    },
    {
        "id": "BLACKSPOT_A470_LLANIDLOES_SEVERN",
        "name": "A470 / A483 Mid-Wales Trunk Corridor Node",
        "coords": [-3.5415, 52.4488],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Long rural trunk corridor through Powys with overtaking pinch points and weather/fog hazards.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | POWYS",
        "accentColor": "#F59E0B",
        "threatWeight": 5.5,
        "primaryMetric": "Mid-Wales Trunk | Bend & Visibility Hazard",
        "operationalAction": "Drive to road/visibility conditions and avoid risky overtaking on rural bends.",
    },
    {
        "id": "BLACKSPOT_A40_CARMARTHEN_BYPASS",
        "name": "A40 Carmarthen & St Clears Trunk Bottleneck",
        "coords": [-4.3065, 51.8535],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Key West Wales trunk junction where A40, A48, and A484 routes converge.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | WEST WALES",
        "accentColor": "#F59E0B",
        "threatWeight": 6.1,
        "primaryMetric": "A40 / A48 Convergence | West Wales Trunk",
        "operationalAction": "Watch lane merges and approach speeds on West Wales trunk junctions.",
    },
    {
        "id": "BLACKSPOT_M4_PORT_TALBOT_J40_J41",
        "name": "M4 Port Talbot & Baglan Corridor Bottleneck",
        "coords": [-3.8020, 51.5980],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "High-volume motorway corridor prone to incident delays, lane closures, and heavy traffic queues.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | M4",
        "accentColor": "#F59E0B",
        "threatWeight": 6.8,
        "primaryMetric": "M4 South Wales Corridor | High Queue Risk",
        "operationalAction": "Check Traffic Wales advisories and maintain safe following distances in queues.",
    },
    {
        "id": "BLACKSPOT_M4_NEWPORT_BRYNGLAS",
        "name": "M4 Newport & Brynglas Tunnels Bottleneck",
        "coords": [-3.0120, 51.5960],
        "category": "hazards",
        "plainBadge": "ROAD COLLISION / BOTTLENECK",
        "plainSummary": "Major South-East Wales motorway choke point with frequent congestion and speed/lane restrictions.",
        "categoryLabel": "ROAD COLLISION & CORRIDOR BOTTLENECK | M4",
        "accentColor": "#F59E0B",
        "threatWeight": 7.0,
        "primaryMetric": "M4 Newport Choke | Tunnel & Junction Load",
        "operationalAction": "Allow extra transit time and watch for sudden braking in heavy flow.",
    },

    # --- Public CCTV & Traffic Cameras (`PUBLIC CCTV CAMERA` / `PUBLIC TRAFFIC CAMERA`) ---
    {
        "id": "CCTV_TRAFFIC_A55_MENAI_BRITANNIA",
        "name": "A55 Britannia Bridge / Menai Traffic Camera",
        "coords": [-4.1620, 53.2210],
        "category": "baseline",
        "plainBadge": "PUBLIC TRAFFIC CAMERA",
        "plainSummary": "Traffic monitoring camera covering the A55 Britannia crossing and Menai approach.",
        "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Traffic Wales Corridor Camera | A55",
        "operationalAction": "Check Traffic Wales road/bridge advisories during high winds or incidents.",
    },
    {
        "id": "CCTV_TRAFFIC_A55_LLANDUDNO_JCT",
        "name": "A55 Llandudno Junction / Conwy Corridor Camera",
        "coords": [-3.8065, 53.2852],
        "category": "baseline",
        "plainBadge": "PUBLIC TRAFFIC CAMERA",
        "plainSummary": "Public road traffic camera monitoring the A55 / A470 Conwy valley junction.",
        "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Traffic Camera | A55 / A470 Junction",
        "operationalAction": "Verify corridor flow and weather conditions before travel.",
    },
    {
        "id": "CCTV_PUBLIC_BANGOR_CENTRE",
        "name": "Bangor Civic & High Street CCTV Node",
        "coords": [-4.1295, 53.2275],
        "category": "baseline",
        "plainBadge": "PUBLIC CCTV CAMERA",
        "plainSummary": "Public civic/town-centre CCTV reference point in Bangor.",
        "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Public Civic CCTV | Bangor",
        "operationalAction": "Report emergencies to 999 or non-urgent issues to 101.",
    },
    {
        "id": "CCTV_TRAFFIC_A470_CONWY_VALLEY",
        "name": "A470 Llanrwst / Conwy Valley Flood & Road Camera",
        "coords": [-3.7960, 53.1385],
        "category": "baseline",
        "plainBadge": "PUBLIC TRAFFIC CAMERA",
        "plainSummary": "Road/river corridor camera reference along the A470 Conwy valley.",
        "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "A470 Valley Corridor Camera",
        "operationalAction": "Check river and road status during heavy rain.",
    },
    {
        "id": "CCTV_PUBLIC_ABERYSTWYTH_HARBOUR",
        "name": "Aberystwyth Promenade & Harbour CCTV Node",
        "coords": [-4.0845, 52.4155],
        "category": "baseline",
        "plainBadge": "PUBLIC CCTV CAMERA",
        "plainSummary": "Public seafront/harbour CCTV reference point in Aberystwyth.",
        "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Public Seafront CCTV | Aberystwyth",
        "operationalAction": "Monitor coastal conditions and follow local safety signage.",
    },
    {
        "id": "CCTV_TRAFFIC_SWANSEA_M4_J42",
        "name": "M4 / A483 Swansea Bay Approach Traffic Camera",
        "coords": [-3.9412, 51.6252],
        "category": "baseline",
        "plainBadge": "PUBLIC TRAFFIC CAMERA",
        "plainSummary": "Public road traffic camera covering the Swansea / A483 / M4 approach corridor.",
        "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Traffic Camera | Swansea Corridor",
        "operationalAction": "Check traffic advisories during peak periods or weather alerts.",
    },
    {
        "id": "CCTV_PUBLIC_CARDIFF_CENTRE",
        "name": "Cardiff Central & Civic Corridor CCTV Node",
        "coords": [-3.1792, 51.4758],
        "category": "baseline",
        "plainBadge": "PUBLIC CCTV CAMERA",
        "plainSummary": "Public civic and transit-corridor CCTV reference point in central Cardiff.",
        "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Public Civic CCTV | Cardiff",
        "operationalAction": "Call 999 for emergencies or 101 for non-emergency police reports.",
    },
    {
        "id": "CCTV_TRAFFIC_M4_MAGOR_SEVERN",
        "name": "M4 Magor / Severn Crossing Approach Camera",
        "coords": [-2.8250, 51.5820],
        "category": "baseline",
        "plainBadge": "PUBLIC TRAFFIC CAMERA",
        "plainSummary": "Strategic motorway traffic camera monitoring the M4 Severn approach in Monmouthshire.",
        "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
        "accentColor": "#38BDF8",
        "threatWeight": 0.0,
        "primaryMetric": "Strategic Motorway Camera | M4",
        "operationalAction": "Verify M4/M48 wind and incident notices before crossing.",
    },
]

EXTRA_MODERATE_AND_INFO_ZONES: List[Dict[str, Any]] = [
    # Additional Moderate Threat: Cellular Dead Zones (`CELLULAR DEAD ZONE`)
    {
        "id": "SIG_DEAD_LLYN_PENINSULA_WEST",
        "name": "Western Llŷn & Mynydd Mawr Cellular Blackout Zone",
        "geom_type": "line",
        "coords": [[-4.7550, 52.8150], [-4.6350, 52.8450], [-4.5250, 52.8650]],
        "buffer_m": 1650.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "plainSummary": "Rural western Llŷn coastal and upland area with intermittent or zero mobile reception.",
        "metric": "Cellular Shadow | Western Llŷn",
        "action": "Cache offline maps and waypoints before travelling into western Llŷn.",
    },
    {
        "id": "SIG_DEAD_PRESELI_PEMBROKE_UPLANDS",
        "name": "Preseli Hills & Gwaun Valley Cellular Dead Zone",
        "geom_type": "line",
        "coords": [[-4.8450, 51.9450], [-4.7450, 51.9580], [-4.6350, 51.9350]],
        "buffer_m": 1750.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.6,
        "plainSummary": "Upland ridge and wooded valley in Pembrokeshire with cellular signal drop.",
        "metric": "Upland Blackout | Preseli Ridge",
        "action": "Use offline navigation and carry spare battery/radio backup.",
    },
    {
        "id": "SIG_DEAD_FFESTINIOG_MOELWYN",
        "name": "Moelwyn & Upper Cwmorthin Cellular Shadow",
        "geom_type": "line",
        "coords": [[-4.0150, 52.9950], [-3.9750, 52.9820], [-3.9420, 52.9650]],
        "buffer_m": 1250.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.4,
        "plainSummary": "Steep slate-mountain valleys around Moelwyn with terrain-blocked mobile signal.",
        "metric": "Mountain Valley Shadow | Ffestiniog",
        "action": "Rely on offline maps and compass bearings in steep mountain cwms.",
    },

    # Additional Moderate Threat: Slope & Weather Exposure (`SLOPE INSTABILITY CORRIDOR`)
    {
        "id": "SLOPE_LLANBERIS_PASS_SCREE",
        "name": "Llanberis Pass & Cwm Glas Steep Scree / Rockfall Zone",
        "geom_type": "line",
        "coords": [[-4.0520, 53.0920], [-4.0320, 53.0810], [-4.0120, 53.0710]],
        "buffer_m": 420.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "ROCKFALL & ICE ROAD",
        "accentColor": "#FFB800",
        "threatWeight": 7.4,
        "plainSummary": "Steep mountain pass slopes exposed to rockfall, wet-rock slip, and winter wind/ice.",
        "metric": "Slope & Weather Exposure | Llanberis Pass",
        "action": "Watch for rockfall/ice after rain or frost and check pass weather.",
    },
    {
        "id": "SLOPE_SWANSEA_VALLEY_CLYNE",
        "name": "Swansea & Neath Valley Steep Slope / Weather Exposure",
        "geom_type": "line",
        "coords": [[-3.9120, 51.6750], [-3.8450, 51.6920], [-3.7750, 51.7120]],
        "buffer_m": 520.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "ROCKFALL & ICE ROAD",
        "accentColor": "#FFB800",
        "threatWeight": 7.1,
        "plainSummary": "Steep valley slopes and exposed ridges subject to heavy-rain runoff and wind exposure.",
        "metric": "Valley Slope & Weather Exposure",
        "action": "Avoid steep saturated banks and check road advisories in severe weather.",
    },

    # Additional Info Layers: Water Pollution (`WATER POLLUTION & DISCHARGE ZONE`)
    {
        "id": "INFO_WATER_POLLUTION_MILFORD_HAVEN",
        "name": "Milford Haven Waterway & Cleddau Estuary Runoff Watch",
        "geom_type": "line",
        "coords": [[-5.0550, 51.7050], [-4.9750, 51.7120], [-4.9050, 51.7350]],
        "buffer_m": 1250.0,
        "category": "hazards",
        "categoryLabel": "WATER POLLUTION & DISCHARGE ZONE",
        "plainBadge": "SEWAGE WORKS",
        "accentColor": "#8B5A2B",
        "threatWeight": 5.6,
        "plainSummary": "Estuarine water-quality & industrial/urban runoff watch zone. Treat all water before use.",
        "metric": "Estuary Runoff Watch | Filter + Boil 60s",
        "action": "Do not drink untreated estuarine/surface water; use verified supply or filter + boil 60s.",
    },
    {
        "id": "INFO_WATER_POLLUTION_DEE_ESTUARY",
        "name": "Dee Estuary & Deeside Water Quality / Discharge Watch",
        "geom_type": "line",
        "coords": [[-3.1850, 53.2850], [-3.1050, 53.2420], [-3.0350, 53.2050]],
        "buffer_m": 1200.0,
        "category": "hazards",
        "categoryLabel": "WATER POLLUTION & DISCHARGE ZONE",
        "plainBadge": "SEWAGE WORKS",
        "accentColor": "#8B5A2B",
        "threatWeight": 5.5,
        "plainSummary": "Estuarine discharge & water-quality watch corridor along the Dee.",
        "metric": "Dee Estuary Watch | Filter + Boil 60s",
        "action": "Avoid drawing untreated surface water near estuary discharges; filter and boil 60s.",
    },

    # Additional Info Layers: Traffic (`ROAD TRAFFIC & CORRIDOR LOAD ZONE`)
    {
        "id": "INFO_TRAFFIC_A487_WEST_SPINE",
        "name": "A487 West Wales Trunk Traffic Corridor (Porthmadog - Aberystwyth - Haverfordwest)",
        "geom_type": "line",
        "coords": [[-4.1325, 52.9295], [-4.0815, 52.4142], [-4.3065, 51.8535], [-4.9665, 51.8125]],
        "buffer_m": 1350.0,
        "category": "baseline",
        "categoryLabel": "ROAD TRAFFIC & CORRIDOR LOAD ZONE",
        "plainBadge": "PETROL STATION",
        "accentColor": "#F59E0B",
        "threatWeight": 0.0,
        "primaryMetric": "A487 West Spine | Seasonal & Trunk Load",
        "operationalAction": "Check Traffic Wales road/bridge updates and plan fuel stops in rural stretches.",
    },
    {
        "id": "INFO_TRAFFIC_A483_POWYS_SOUTH",
        "name": "A483 Mid & South Wales Trunk Traffic Corridor (Newtown - Llandovery - Swansea)",
        "geom_type": "line",
        "coords": [[-3.3140, 52.5130], [-3.4120, 52.2380], [-3.7985, 51.9920], [-3.9412, 51.6252]],
        "buffer_m": 1300.0,
        "category": "baseline",
        "categoryLabel": "ROAD TRAFFIC & CORRIDOR LOAD ZONE",
        "plainBadge": "PETROL STATION",
        "accentColor": "#F59E0B",
        "threatWeight": 0.0,
        "primaryMetric": "A483 Corridor | Mid-to-South Wales Load",
        "operationalAction": "Monitor Traffic Wales route advisories and winter/flood conditions.",
    },

    # Additional Info Layers: Population (`POPULATION DENSITY & SETTLEMENT ZONE`)
    {
        "id": "INFO_POPULATION_CEREDIGION_WEST_COAST",
        "name": "Aberystwyth & West Wales Coastal Settlement Zone",
        "geom_type": "line",
        "coords": [[-4.0815, 52.4142], [-4.3065, 51.8535], [-4.9665, 51.8125]],
        "buffer_m": 2600.0,
        "category": "baseline",
        "categoryLabel": "POPULATION DENSITY & SETTLEMENT ZONE",
        "plainBadge": "MARITIME / COASTAL HUB",
        "accentColor": "#8B9BFF",
        "threatWeight": 0.0,
        "primaryMetric": "Settlement & Services Zone | West Wales",
        "operationalAction": "Use town hubs for provisions, fuel, and medical services.",
    },
    {
        "id": "INFO_POPULATION_DEESIDE_WREXHAM_NE",
        "name": "Wrexham, Mold & Deeside Settlement Zone (North-East Wales)",
        "geom_type": "line",
        "coords": [[-3.0112, 53.0472], [-3.1420, 53.1620], [-3.0420, 53.2180]],
        "buffer_m": 2700.0,
        "category": "baseline",
        "categoryLabel": "POPULATION DENSITY & SETTLEMENT ZONE",
        "plainBadge": "MARITIME / COASTAL HUB",
        "accentColor": "#8B9BFF",
        "threatWeight": 0.0,
        "primaryMetric": "Settlement & Services Zone | North-East Wales",
        "operationalAction": "Identify secondary routes in case urban/corridor congestion builds.",
    },
]

# Strictly inland/land-centered clusters so generated rural nodes sit on Welsh land, not in the sea.
RURAL_WELSH_CLUSTERS = [
    ("RURAL_POWYS_NORTH", "Upper Severn & Montgomeryshire Rural", -3.45, 52.52, 0.22, 0.14),
    ("RURAL_POWYS_MID", "Radnor & Wye Upland Rural", -3.30, 52.26, 0.22, 0.14),
    ("RURAL_POWYS_SOUTH", "Epynt & Upper Usk Rural", -3.52, 52.04, 0.20, 0.12),
    ("RURAL_CEREDIGION_INLAND", "Cambrian Foothills & Teifi Valley", -3.92, 52.24, 0.16, 0.14),
    ("RURAL_MEIRIONNYDD", "Aran, Rhinogydd & Mawddach Rural", -3.82, 52.78, 0.16, 0.12),
    ("RURAL_CARMARTHEN_INLAND", "Tywi & Cothi Rural Uplands", -4.00, 51.96, 0.20, 0.12),
    ("RURAL_CLWYD_BERWYN", "Clwydian & Berwyn Rural Uplands", -3.35, 53.04, 0.18, 0.12),
    ("NW_ERYRI_INLAND", "Eryri & Betws Inland", -3.96, 53.08, 0.14, 0.10),
    ("SW_SOUTH_VALLEYS", "South Wales Valleys Inland", -3.55, 51.68, 0.20, 0.10),
    ("SW_USK_MONMOUTH", "Usk & Monmouthshire Inland", -2.98, 51.72, 0.16, 0.10),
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
    return WALES_LAND_UNION.contains(Point(lon, lat))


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


def _meander_line(pts: List[Tuple[float, float]], steps_per_seg: int = 4, jitter_deg: float = 0.012, seed: int = 42) -> LineString:
    rng = random.Random(seed)
    out: List[Tuple[float, float]] = []
    n = len(pts)
    for i in range(n - 1):
        x0, y0 = pts[i]
        x1, y1 = pts[i + 1]
        dx, dy = x1 - x0, y1 - y0
        length = math.hypot(dx, dy) or 1e-6
        nx, ny = -dy / length, dx / length
        for s in range(steps_per_seg):
            t = s / steps_per_seg
            env = math.sin(math.pi * t)
            offset = rng.uniform(-jitter_deg, jitter_deg) * env
            out.append((round(x0 + dx * t + nx * offset, 6), round(y0 + dy * t + ny * offset, 6)))
    out.append((round(pts[-1][0], 6), round(pts[-1][1], 6)))
    return LineString(out)


def _organic_lobe_union(centers: List[Tuple[float, float]], radii_m: List[float], seed: int = 101) -> Any:
    rng = random.Random(seed)
    gdf = gpd.GeoDataFrame([{"geometry": Point(c)} for c in centers], crs="EPSG:4326").to_crs(epsg=27700)
    lobes = []
    for idx, geom in enumerate(gdf.geometry):
        r = radii_m[idx % len(radii_m)] * rng.uniform(0.82, 1.24)
        lobes.append(geom.buffer(r, resolution=28, cap_style="round", join_style="round"))
    merged = unary_union(lobes)
    return merged.simplify(tolerance=28.0, preserve_topology=True)


def make_three_ring_cloud_polygons(
    geom_wgs84: Any,
    core_buffer_m: float,
    mid_extra_m: float,
    halo_extra_m: float,
    base_props: Dict[str, Any],
) -> List[Dict[str, Any]]:
    seed_val = abs(hash(str(base_props.get("id", "zone")))) % 100000
    if isinstance(geom_wgs84, LineString) and len(geom_wgs84.coords) >= 2:
        pts = [(float(c[0]), float(c[1])) for c in geom_wgs84.coords]
        dense_pts: List[Tuple[float, float]] = []
        rng_c = random.Random(seed_val)
        for i in range(len(pts) - 1):
            x0, y0 = pts[i]
            x1, y1 = pts[i + 1]
            dx, dy = x1 - x0, y1 - y0
            seg_len = math.hypot(dx, dy) or 1e-6
            nx, ny = -dy / seg_len, dx / seg_len
            sub_steps = max(5, int(seg_len / 0.045))
            for s in range(sub_steps):
                t = s / sub_steps
                wave = math.sin(math.pi * t) * rng_c.uniform(-0.022, 0.022)
                along = rng_c.uniform(-0.012, 0.012) * math.sin(math.pi * t)
                dense_pts.append((
                    x0 + dx * t + nx * wave + (dx / seg_len) * along,
                    y0 + dy * t + ny * wave + (dy / seg_len) * along,
                ))
        dense_pts.append(pts[-1])
        bng_lobes = _organic_lobe_union(
            dense_pts,
            [core_buffer_m * 0.78, core_buffer_m * 0.58, core_buffer_m * 0.66],
            seed=seed_val,
        )
        core_geom = bng_lobes.buffer(core_buffer_m * 0.22, resolution=24).simplify(tolerance=26.0, preserve_topology=True)
        mid_geom = bng_lobes.buffer(core_buffer_m * 0.22 + mid_extra_m, resolution=24).simplify(tolerance=34.0, preserve_topology=True)
        halo_geom = bng_lobes.buffer(core_buffer_m * 0.22 + halo_extra_m, resolution=24).simplify(tolerance=42.0, preserve_topology=True)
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
    elif isinstance(geom_wgs84, Point):
        cx, cy = float(geom_wgs84.x), float(geom_wgs84.y)
        rng = random.Random(seed_val)
        lobe_centers = [(cx, cy)]
        for k in range(4):
            ang = (2 * math.pi * k) / 4 + rng.uniform(-0.35, 0.35)
            dist_deg = rng.uniform(0.012, 0.028)
            lobe_centers.append((cx + math.cos(ang) * dist_deg, cy + math.sin(ang) * dist_deg))
        bng_lobes = _organic_lobe_union(
            lobe_centers,
            [core_buffer_m * 0.72, core_buffer_m * 0.55, core_buffer_m * 0.48],
            seed=seed_val,
        )
        core_geom = bng_lobes.buffer(core_buffer_m * 0.25, resolution=24).simplify(tolerance=24.0, preserve_topology=True)
        mid_geom = bng_lobes.buffer(core_buffer_m * 0.25 + mid_extra_m, resolution=24).simplify(tolerance=32.0, preserve_topology=True)
        halo_geom = bng_lobes.buffer(core_buffer_m * 0.25 + halo_extra_m, resolution=24).simplify(tolerance=40.0, preserve_topology=True)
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

    gdf = gpd.GeoDataFrame([{"geometry": geom_wgs84}], crs="EPSG:4326").to_crs(epsg=27700)
    raw_bng = gdf.geometry.iloc[0]

    core_geom = raw_bng.buffer(core_buffer_m, resolution=24, cap_style="round", join_style="round").simplify(
        tolerance=24.0, preserve_topology=True
    )
    mid_geom = raw_bng.buffer(core_buffer_m + mid_extra_m, resolution=24, cap_style="round", join_style="round").simplify(
        tolerance=32.0, preserve_topology=True
    )
    halo_geom = raw_bng.buffer(core_buffer_m + halo_extra_m, resolution=24, cap_style="round", join_style="round").simplify(
        tolerance=40.0, preserve_topology=True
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


def extract_contact_meta(tags: Dict[str, Any]) -> Dict[str, str]:
    phone = str(
        tags.get("phone")
        or tags.get("contact:phone")
        or tags.get("telephone")
        or ""
    ).strip()
    email = str(
        tags.get("email")
        or tags.get("contact:email")
        or ""
    ).strip()
    website = str(
        tags.get("website")
        or tags.get("contact:website")
        or tags.get("url")
        or ""
    ).strip()
    meta: Dict[str, str] = {}
    if phone:
        meta["phone"] = phone
    if email:
        meta["email"] = email
    if website:
        meta["website"] = website
    parts = [p for p in [f"Tel: {phone}" if phone else "", f"Email: {email}" if email else "", f"Web: {website}" if website else ""] if p]
    if parts:
        meta["contactInfo"] = " | ".join(parts)
    return meta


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
    if tags.get("waterway") == "waterfall" or tags.get("natural") == "waterfall":
        if not is_on_wales_land(lon, lat):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"RESUPPLY_WF_{raw_id}",
                "name": tags.get("name", "Mountain / Stream Waterfall"),
                "category": "resupply",
                "plainBadge": "WATERFALL",
                "plainSummary": "Flowing surface waterfall/cascade. Filter (0.1um) or boil 60s before drinking.",
                "categoryLabel": "OSM HYDROLOGY / WATERFALL",
                "accentColor": "#00E5FF",
                "threatWeight": 0.0,
                "primaryMetric": "Surface Waterfall | Filter or Boil 60s",
                "operationalAction": "Filter with 0.1-micron filter or boil 60s; watch wet rock and high spate flow.",
            },
        }

    if tags.get("amenity") == "fuel":
        if not is_on_wales_land(lon, lat):
            return None
        brand = tags.get("brand") or tags.get("operator") or ""
        default_fuel_name = f"{brand} Petrol Station".strip() if brand else "Petrol & Fuel Station"
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"TRAVEL_FUEL_{raw_id}",
                "name": tags.get("name", default_fuel_name),
                "category": "baseline",
                "plainBadge": "PETROL STATION",
                "plainSummary": "Road fuel station & forecourt reference point (grid power required for pumps).",
                "categoryLabel": "FUEL & ROAD CORRIDOR RESUPPLY",
                "accentColor": "#F59E0B",
                "threatWeight": 0.0,
                "primaryMetric": "Road Fuel Forecourt | Grid Dependent",
                "operationalAction": "Refuel early ahead of severe weather or grid outage advisories.",
            },
        }

    if tags.get("railway") in ("station", "halt"):
        if not is_on_wales_land(lon, lat):
            return None
        if tags.get("station") == "miniature":
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"TRAVEL_RAIL_{raw_id}",
                "name": tags.get("name", "Rail Station"),
                "category": "baseline",
                "plainBadge": "RAIL STATION",
                "plainSummary": "Passenger rail station or halt along the Welsh rail network.",
                "categoryLabel": "RAIL TRANSIT NODE",
                "accentColor": "#38BDF8",
                "threatWeight": 0.0,
                "primaryMetric": "Passenger Rail Stop",
                "operationalAction": "Verify Transport for Wales / GWR service status during weather alerts.",
            },
        }

    shop_val = str(tags.get("shop", "")).lower()
    amenity_val = str(tags.get("amenity", "")).lower()
    tourism_val = str(tags.get("tourism", "")).lower()
    if amenity_val == "police":
        if not is_on_wales_land(lon, lat):
            return None
        props_out = {
            "id": f"OFFICIAL_POLICE_{raw_id}",
            "name": tags.get("name", "Police Station"),
            "category": "baseline",
            "plainBadge": "POLICE STATION",
            "plainSummary": "Statutory police station or local policing post. Call 999 in emergencies or 101 for non-urgent reports.",
            "categoryLabel": "STATUTORY EMERGENCY HUB | POLICE",
            "accentColor": "#3B82F6",
            "threatWeight": 0.0,
            "primaryMetric": "Statutory Police Hub | Call 999 / 101",
            "operationalAction": "Call 999 in emergencies or 101 for non-emergency policing enquiries.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if amenity_val == "toilets":
        if not is_on_wales_land(lon, lat):
            return None
        props_out = {
            "id": f"SHELTER_TOILET_{raw_id}",
            "name": tags.get("name", "Public Toilets"),
            "category": "baseline",
            "plainBadge": "PUBLIC TOILETS",
            "plainSummary": "Public sanitation & toilet facility reference point.",
            "categoryLabel": "SHELTER & SANITATION | PUBLIC TOILETS",
            "accentColor": "#84CC16",
            "threatWeight": 0.0,
            "primaryMetric": "Public Sanitation Facility",
            "operationalAction": "Verify seasonal opening hours locally.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if amenity_val in ("community_centre", "social_centre", "townhall"):
        if not is_on_wales_land(lon, lat):
            return None
        props_out = {
            "id": f"SHELTER_COMMUNITY_{raw_id}",
            "name": tags.get("name", "Community Centre / Hall"),
            "category": "baseline",
            "plainBadge": "COMMUNITY CENTRE",
            "plainSummary": "Community hall or civic centre; commonly activated as a local rest/reception hub during outages.",
            "categoryLabel": "SHELTER & COMMUNITY HUB | COMMUNITY CENTRE",
            "accentColor": "#65A30D",
            "threatWeight": 0.0,
            "primaryMetric": "Community Rest & Reception Hub",
            "operationalAction": "Check local council/community notices for rest-centre activation during emergencies.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    man_made_val = str(tags.get("man_made", "")).lower()
    landuse_val = str(tags.get("landuse", "")).lower()
    leisure_val = str(tags.get("leisure", "")).lower()

    if man_made_val == "wastewater_plant" or landuse_val == "wastewater_plant":
        if not is_on_wales_land(lon, lat):
            return None
        props_out = {
            "id": f"WATER_SEWAGE_{raw_id}",
            "name": tags.get("name", "Sewage / Wastewater Treatment Works"),
            "category": "resupply",
            "plainBadge": "SEWAGE WORKS",
            "plainSummary": "Wastewater treatment works; downstream river water carries high contamination risk.",
            "categoryLabel": "WATER HYGIENE & CONTAMINATION HAZARD | SEWAGE WORKS",
            "accentColor": "#0284C7",
            "threatWeight": 6.5,
            "primaryMetric": "Wastewater Works | Do Not Draw Downstream Water",
            "operationalAction": "Never collect surface water downstream of sewage treatment outfalls.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if leisure_val in ("park", "recreation_ground", "village_green", "common") or landuse_val in ("village_green", "recreation_ground"):
        if not is_on_wales_land(lon, lat):
            return None
        park_name = str(tags.get("name", "")).strip()
        if not park_name:
            return None
        props_out = {
            "id": f"BASE_PARK_{raw_id}",
            "name": park_name,
            "category": "baseline",
            "plainBadge": "PUBLIC PARK / GREENSPACE",
            "plainSummary": "Public park or community greenspace reference point.",
            "categoryLabel": "BASE LAYERS | PUBLIC PARK / GREENSPACE",
            "accentColor": "#22C55E",
            "threatWeight": 0.0,
            "primaryMetric": "Public Park / Open Greenspace",
            "operationalAction": "Open-air public greenspace; follow local council bye-laws.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if tourism_val == "hotel":
        if not is_on_wales_land(lon, lat):
            return None
        props_out: Dict[str, Any] = {
            "id": f"SHELTER_HOTEL_{raw_id}",
            "name": tags.get("name", "Hotel"),
            "category": "baseline",
            "plainBadge": "HOTEL",
            "plainSummary": "Hotel accommodation reference point for shelter or rest.",
            "categoryLabel": "SHELTER & ACCOMMODATION | HOTEL",
            "accentColor": "#84CC16",
            "threatWeight": 0.0,
            "primaryMetric": "Hotel Accommodation",
            "operationalAction": "Verify room availability and local access conditions.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if tourism_val in ("hostel", "guest_house", "bed_and_breakfast", "chalet", "apartment"):
        if not is_on_wales_land(lon, lat):
            return None
        badge = "HOSTEL" if tourism_val == "hostel" else "GUEST HOUSE / B&B"
        default_name = "Hostel" if tourism_val == "hostel" else "Guest House / B&B"
        props_out = {
            "id": f"SHELTER_BNB_{raw_id}",
            "name": tags.get("name", default_name),
            "category": "baseline",
            "plainBadge": badge,
            "plainSummary": "Hostel or bed-and-breakfast shelter reference point.",
            "categoryLabel": "SHELTER & ACCOMMODATION | HOSTELS/B&B'S",
            "accentColor": "#65A30D",
            "threatWeight": 0.0,
            "primaryMetric": badge,
            "operationalAction": "Confirm availability and check-in details directly with host.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if tourism_val in ("camp_site", "caravan_site"):
        if not is_on_wales_land(lon, lat):
            return None
        props_out = {
            "id": f"SHELTER_CAMP_{raw_id}",
            "name": tags.get("name", "Campsite / Caravan Site"),
            "category": "baseline",
            "plainBadge": "CAMPING",
            "plainSummary": "Designated campsite or caravan pitch reference point.",
            "categoryLabel": "SHELTER & ACCOMMODATION | CAMPING",
            "accentColor": "#A3E635",
            "threatWeight": 0.0,
            "primaryMetric": "Campsite / Caravan Pitch",
            "operationalAction": "Observe site rules, pitch safety, and weather advisories.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if tags.get("amenity") == "bench" or tags.get("highway") == "rest_area":
        if not is_on_wales_land(lon, lat):
            return None
        props_out = {
            "id": f"SHELTER_REST_{raw_id}",
            "name": tags.get("name", "Trail / Roadside Rest Point"),
            "category": "baseline",
            "plainBadge": "REST POINT",
            "plainSummary": "Rest bench or roadside rest point for short recovery pauses.",
            "categoryLabel": "SHELTER & ACCOMMODATION | REST POINTS",
            "accentColor": "#BEF264",
            "threatWeight": 0.0,
            "primaryMetric": "Rest Point / Seating",
            "operationalAction": "Use for short pauses; carry weather protection and water.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if shop_val in ("car_repair", "tyres", "motorcycle"):
        if not is_on_wales_land(lon, lat):
            return None
        props_out = {
            "id": f"TRAVEL_GARAGE_{raw_id}",
            "name": tags.get("name", "Vehicle Mechanics Garage"),
            "category": "baseline",
            "plainBadge": "MECHANICS GARAGE",
            "plainSummary": "Vehicle repair / tyre / mechanics workshop reference point.",
            "categoryLabel": "TRAVEL INFRASTRUCTURE | MECHANICS GARAGES",
            "accentColor": "#FBBF24",
            "threatWeight": 0.0,
            "primaryMetric": "Vehicle Repair & Mechanics",
            "operationalAction": "Call ahead to confirm workshop hours and mechanical availability.",
        }
        props_out.update(extract_contact_meta(tags))
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": props_out,
        }

    if shop_val == "supermarket":
        if not is_on_wales_land(lon, lat):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"FOOD_SUPERMARKET_{raw_id}",
                "name": tags.get("name", "Supermarket"),
                "category": "resupply",
                "plainBadge": "SUPERMARKET",
                "plainSummary": "Large grocery & provisions supermarket.",
                "categoryLabel": "FOOD & PROVISIONS | SUPERMARKET",
                "accentColor": "#7B8CFF",
                "threatWeight": 0.0,
                "primaryMetric": "Supermarket Provisions Node",
                "operationalAction": "Verify local opening status; requires grid/backup power for card tills.",
            },
        }
    if shop_val in ("convenience", "general", "greengrocer", "bakery", "butcher", "farm", "deli"):
        if not is_on_wales_land(lon, lat):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"FOOD_STORE_{raw_id}",
                "name": tags.get("name", "Local Food Store"),
                "category": "resupply",
                "plainBadge": "FOOD STORE",
                "plainSummary": "Local convenience or specialist food store.",
                "categoryLabel": "FOOD & PROVISIONS | FOOD STORE",
                "accentColor": "#7B8CFF",
                "threatWeight": 0.0,
                "primaryMetric": "Local Food Store Node",
                "operationalAction": "Carry cash backup in case local card terminals lose connectivity.",
            },
        }
    if amenity_val == "pub":
        if not is_on_wales_land(lon, lat):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"FOOD_PUB_{raw_id}",
                "name": tags.get("name", "Public House / Inn"),
                "category": "resupply",
                "plainBadge": "PUB",
                "plainSummary": "Local pub or village inn; often a community focal point in rural Wales.",
                "categoryLabel": "FOOD & COMMUNITY HUB | PUB",
                "accentColor": "#7B8CFF",
                "threatWeight": 0.0,
                "primaryMetric": "Public House / Village Inn",
                "operationalAction": "Verify local opening hours.",
            },
        }
    if amenity_val == "restaurant":
        if not is_on_wales_land(lon, lat):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"FOOD_RESTAURANT_{raw_id}",
                "name": tags.get("name", "Restaurant"),
                "category": "resupply",
                "plainBadge": "RESTAURANT",
                "plainSummary": "Prepared-food restaurant location.",
                "categoryLabel": "FOOD & PROVISIONS | RESTAURANT",
                "accentColor": "#7B8CFF",
                "threatWeight": 0.0,
                "primaryMetric": "Restaurant Node",
                "operationalAction": "Verify local opening status.",
            },
        }
    if amenity_val in ("cafe", "fast_food"):
        if not is_on_wales_land(lon, lat):
            return None
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"FOOD_CAFE_{raw_id}",
                "name": tags.get("name", "Cafe / Takeaway"),
                "category": "resupply",
                "plainBadge": "CAFE & TAKEAWAY",
                "plainSummary": "Cafe or takeaway hot-food outlet.",
                "categoryLabel": "FOOD & PROVISIONS | CAFE & TAKEAWAY",
                "accentColor": "#7B8CFF",
                "threatWeight": 0.0,
                "primaryMetric": "Cafe / Takeaway Node",
                "operationalAction": "Verify local opening hours.",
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
    if str(tags.get("man_made", "")).lower() == "surveillance":
        if not is_on_wales_land(lon, lat):
            return None
        surv_type = str(tags.get("surveillance:type", "") or tags.get("surveillance", "")).lower()
        is_traffic = "traffic" in surv_type or "speed" in surv_type or "anpr" in surv_type
        badge = "PUBLIC TRAFFIC CAMERA" if is_traffic else "PUBLIC CCTV CAMERA"
        default_name = "Public Traffic / Road Camera" if is_traffic else "Public CCTV Camera"
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
            "properties": {
                "id": f"BASELINE_CCTV_{raw_id}",
                "name": tags.get("name", default_name),
                "category": "baseline",
                "plainBadge": badge,
                "plainSummary": "Public surveillance/traffic camera reference point along Welsh roads or civic spaces.",
                "categoryLabel": "PUBLIC SURVEILLANCE & TRAFFIC TELEMETRY",
                "accentColor": "#94A3B8",
                "threatWeight": 0.0,
                "primaryMetric": badge,
                "operationalAction": "Verify official Traffic Wales / local council camera status when available.",
            },
        }
    return None


def harvest_live_overpass() -> List[Dict[str, Any]]:
    headers = {"User-Agent": "DatumZero-ETL/3.7 (https://github.com/LeonOsiris/datum-zero-data)"}
    features: List[Dict[str, Any]] = []
    seen = set()

    for idx, (tile_name, (min_lon, min_lat, max_lon, max_lat)) in enumerate(WALES_QUERY_TILES):
        bbox_str = f"{min_lat},{min_lon},{max_lat},{max_lon}"
        query = f"""
        [out:json][timeout:18];
        (
          node["natural"="spring"]({bbox_str});
          nwr["waterway"="waterfall"]({bbox_str});
          nwr["natural"="waterfall"]({bbox_str});
          nwr["amenity"~"^(drinking_water|shelter|hospital|clinic|pharmacy|fire_station|police|toilets|community_centre|social_centre|townhall|ferry_terminal|fuel|pub|restaurant|cafe|fast_food)$"]({bbox_str});
          nwr["man_made"~"^(wastewater_plant|water_well|water_tower|reservoir_covered|mast|slipway)$"]({bbox_str});
          nwr["leisure"~"^(park|recreation_ground|village_green|common)$"]["name"]({bbox_str});
          nwr["shop"~"^(supermarket|convenience|general|greengrocer|bakery|butcher|farm|deli|car_repair|tyres)$"]({bbox_str});
          nwr["tourism"~"^(hotel|hostel|guest_house|bed_and_breakfast|camp_site|caravan_site|wilderness_hut|alpine_hut)$"]({bbox_str});
          node["amenity"="bench"]({bbox_str});
          node["railway"~"^(station|halt)$"]({bbox_str});
          nwr["man_made"~"^(water_well|water_tower|reservoir_covered|mast|slipway)$"]({bbox_str});
          nwr["tourism"~"^(wilderness_hut|alpine_hut)$"]({bbox_str});
          nwr["emergency"~"^(defibrillator|lifeboat_station|mountain_rescue)$"]({bbox_str});
          nwr["aeroway"~"^(aerodrome|airstrip|helipad)$"]({bbox_str});
          nwr["harbour"="yes"]({bbox_str});
          nwr["seamark:harbour:category"]({bbox_str});
          node["ford"="yes"]["highway"]({bbox_str});
          node["mountain_pass"="yes"]({bbox_str});
          nwr["man_made"="surveillance"]({bbox_str});
        );
        out center;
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
            el_type = el.get("type")
            if el_type not in ("node", "way", "relation") or not el.get("id"):
                continue
            raw_id = f"{el_type}_{el['id']}"
            center = el.get("center") or {}
            lat = el.get("lat") if el.get("lat") is not None else center.get("lat")
            lon = el.get("lon") if el.get("lon") is not None else center.get("lon")
            if raw_id in seen or lat is None or lon is None:
                continue
            feat = build_point_feature(raw_id, float(lon), float(lat), el.get("tags", {}))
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

    def _handle_point(self, raw_id: str, lon: float, lat: float, tags: Dict[str, Any]) -> None:
        if not (WALES_BBOX[0] <= lon <= WALES_BBOX[2] and WALES_BBOX[1] <= lat <= WALES_BBOX[3]):
            return
        if raw_id in self.seen:
            return
        feat = build_point_feature(raw_id, lon, lat, tags)
        if feat and is_valid_point_placement(feat):
            self.seen.add(raw_id)
            self.features.append(feat)

    def node(self, n: osmium.osm.Node) -> None:
        if not n.location.valid():
            return
        self._handle_point(
            f"node_{n.id}",
            float(n.location.lon),
            float(n.location.lat),
            {k: v for k, v in n.tags},
        )

    def way(self, w: osmium.osm.Way) -> None:
        if not w.tags:
            return
        coords = [(float(nd.lon), float(nd.lat)) for nd in w.nodes if nd.location.valid()]
        if not coords:
            return
        lon = sum(c[0] for c in coords) / len(coords)
        lat = sum(c[1] for c in coords) / len(coords)
        self._handle_point(f"way_{w.id}", lon, lat, {k: v for k, v in w.tags})


def download_pbf_with_resume(dest_path: Path, max_attempts: int = 5) -> bool:
    base_headers = {"User-Agent": "DatumZero-ETL/3.7 (https://github.com/LeonOsiris/datum-zero-data)"}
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
            handler.apply_file(str(pbf_path), locations=True)
            logging.info("Geofabrik PBF harvested %d valid OSM features.", len(handler.features))
            return handler.features
        except Exception as exc:
            logging.warning("PBF parse skipped (%s).", exc)
            return []


def build_rural_and_regional_points() -> List[Dict[str, Any]]:
    """Deterministic on-land rural & regional Wales point nodes."""
    rng = random.Random(20261208)
    features: List[Dict[str, Any]] = []
    idx = 1

    for hub_code, hub_label, clon, clat, dlon, dlat in RURAL_WELSH_CLUSTERS:
        placed = 0
        attempts = 0
        while placed < 28 and attempts < 250:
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



# Multi-tier Welsh road corridors (Tier 1 = Green #22C55E, Tier 2 = Yellow #EAB308, Tier 3 = Orange #F97316, Tier 4 = Red #EF4444)
WELSH_TRAFFIC_CORRIDORS: List[Dict[str, Any]] = [
    # Tier 4 (Red #EF4444) — High-volume Motorway & Primary Trunk Corridors
    {"id": "TRF_CORR_M4_SOUTH_WALES", "name": "M4 South Wales Motorway Corridor (Newport - Cardiff - Port Talbot - Swansea)", "tier": 4, "coords": [[-2.7120, 51.5880], [-2.9980, 51.5880], [-3.1792, 51.4980], [-3.4250, 51.5080], [-3.5755, 51.5192], [-3.7820, 51.5840], [-3.9355, 51.6520]]},
    {"id": "TRF_CORR_A55_NORTH_COAST", "name": "A55 North Wales Coast Trunk Corridor (Chester/Deeside - Rhyl - Conwy - Bangor - Holyhead)", "tier": 4, "coords": [[-2.9778, 53.1781], [-3.2350, 53.2350], [-3.4922, 53.3204], [-3.7267, 53.2932], [-3.8295, 53.2801], [-3.9480, 53.2620], [-4.1620, 53.2210], [-4.3820, 53.2780], [-4.6322, 53.3082]]},

    # Tier 3 (Orange #F97316) — Major Inter-Regional Trunk A-Roads
    {"id": "TRF_CORR_A470_NORTH_SOUTH", "name": "A470 North-South Central Trunk (Llandudno - Betws - Dolgellau - Newtown - Brecon - Cardiff)", "tier": 3, "coords": [[-3.8276, 53.3241], [-3.8065, 53.2852], [-3.7960, 53.1385], [-3.7995, 53.0920], [-3.8842, 52.7429], [-3.5415, 52.4488], [-3.3141, 52.5132], [-3.3910, 51.9465], [-3.3782, 51.7479], [-3.2850, 51.5420], [-3.1792, 51.4816]]},
    {"id": "TRF_CORR_A40_SOUTH_WEST", "name": "A40 South & West Wales Trunk (Abergavenny - Brecon - Llandovery - Carmarthen - Haverfordwest - Fishguard)", "tier": 3, "coords": [[-3.0180, 51.8220], [-3.3910, 51.9465], [-3.7985, 51.9920], [-4.1520, 51.8640], [-4.3078, 51.8576], [-4.6820, 51.8050], [-4.9697, 51.8017], [-4.9820, 51.9980]]},
    {"id": "TRF_CORR_A465_HEADS_VALLEYS", "name": "A465 Heads of the Valleys Corridor (Abergavenny - Ebbw Vale - Merthyr - Hirwaun - Neath)", "tier": 3, "coords": [[-3.0180, 51.8220], [-3.1850, 51.7880], [-3.3782, 51.7479], [-3.5750, 51.7520], [-3.7980, 51.6650]]},
    {"id": "TRF_CORR_A494_NORTH_EAST", "name": "A494 North-East Wales Corridor (Mold - Ruthin - Corwen - Bala)", "tier": 3, "coords": [[-3.0420, 53.2180], [-3.1420, 53.1620], [-3.3120, 53.1120], [-3.3720, 52.9780], [-3.5915, 52.9095]]},
    {"id": "TRF_CORR_A48_VALE_COAST", "name": "A48 South Wales Corridor (Newport - Cardiff - Cowbridge - Bridgend - Port Talbot - Carmarthen)", "tier": 3, "coords": [[-2.9977, 51.5842], [-3.1792, 51.4816], [-3.4480, 51.4560], [-3.5769, 51.5042], [-3.8020, 51.5980], [-4.1629, 51.6840], [-4.3078, 51.8576]]},

    # Tier 2 (Yellow #EAB308) — Regional A-Roads & West/Mid Connectors
    {"id": "TRF_CORR_A487_WEST_COAST", "name": "A487 West Wales Trunk (Porthmadog - Harlech - Barmouth - Aberystwyth - Cardigan - Haverfordwest)", "tier": 2, "coords": [[-4.1325, 52.9295], [-4.1080, 52.8520], [-4.0560, 52.7180], [-4.0829, 52.4153], [-4.2680, 52.2420], [-4.6580, 52.0830], [-4.9697, 51.8017]]},
    {"id": "TRF_CORR_A483_POWYS_SWANSEA", "name": "A483 Mid & South Corridor (Welshpool - Newtown - Llandrindod - Builth - Llandovery - Swansea)", "tier": 2, "coords": [[-3.1450, 52.6620], [-3.3141, 52.5132], [-3.4120, 52.2380], [-3.3820, 52.1510], [-3.7985, 51.9920], [-3.9436, 51.6214]]},
    {"id": "TRF_CORR_A5_HOLYHEAD_LLANGOLLEN", "name": "A5 Holyhead - Bangor - Betws-y-Coed - Corwen - Llangollen", "tier": 2, "coords": [[-4.6331, 53.3095], [-4.1293, 53.2274], [-4.0280, 53.1420], [-3.8015, 53.0925], [-3.3720, 52.9780], [-3.1250, 52.9720]]},
    {"id": "TRF_CORR_A4086_LLANBERIS_PASS", "name": "A4086 Caernarfon - Llanberis - Pen-y-Pass - Capel Curig", "tier": 2, "coords": [[-4.2741, 53.1394], [-4.1292, 53.1128], [-4.0345, 53.0845], [-3.9480, 53.1020]]},
    {"id": "TRF_CORR_A484_LLANELLI_CARDIGAN", "name": "A484 Llanelli - Carmarthen - Newcastle Emlyn - Cardigan", "tier": 2, "coords": [[-4.1629, 51.6840], [-4.3078, 51.8576], [-4.4680, 52.0360], [-4.6580, 52.0830]]},

    # Tier 1 (Green #22C55E) — Lighter Rural & Secondary Corridors
    {"id": "TRF_CORR_B4343_TEIFI_VALLEY", "name": "B4343 / A485 Teifi & Upper Ceredigion Rural Corridor", "tier": 1, "coords": [[-4.0829, 52.4153], [-3.9820, 52.2820], [-3.9362, 52.2195], [-4.0120, 52.0780]]},
    {"id": "TRF_CORR_B4391_BALA_HIRNANT", "name": "B4391 Bala - Cwm Hirnant - Lake Vyrnwy Rural Route", "tier": 1, "coords": [[-3.5915, 52.9095], [-3.4780, 52.8380], [-3.5160, 52.7620]]},
    {"id": "TRF_CORR_B4519_ELAN_RHAYADER", "name": "B4518 / B4519 Rhayader - Elan Valley - Llanidloes Rural Route", "tier": 1, "coords": [[-3.5138, 52.3005], [-3.6350, 52.2950], [-3.5415, 52.4488]]},
    {"id": "TRF_CORR_A4069_BLACK_MOUNTAIN", "name": "A4069 Llandovery - Black Mountain - Brynamman Route", "tier": 1, "coords": [[-3.7985, 51.9920], [-3.8250, 51.8720], [-3.8820, 51.7850]]},
    {"id": "TRF_CORR_A44_ABERYSTWYTH_PONTERWYD", "name": "A44 Aberystwyth - Devil's Bridge / Ponterwyd - Rhayader", "tier": 1, "coords": [[-4.0829, 52.4153], [-3.8505, 52.3768], [-3.7240, 52.4020], [-3.5138, 52.3005]]},
]

TRAFFIC_TIER_STYLE: Dict[int, Tuple[str, float, str]] = {
    1: ("#22C55E", 2.4, "LIGHT FLOW (TIER 1)"),
    2: ("#EAB308", 3.4, "MODERATE FLOW (TIER 2)"),
    3: ("#F97316", 4.6, "HEAVY CORRIDOR (TIER 3)"),
    4: ("#EF4444", 6.0, "PEAK / CONGESTED (TIER 4)"),
}

# Welsh settlements with approximate relative population weight (higher weight = denser cluster of light-purple dots)
WELSH_SETTLEMENT_CENTERS: List[Tuple[str, float, float, float]] = [
    ("Cardiff", -3.1791, 51.4816, 1.00),
    ("Swansea", -3.9436, 51.6214, 0.92),
    ("Newport", -2.9977, 51.5842, 0.88),
    ("Wrexham", -2.9925, 53.0469, 0.78),
    ("Barry", -3.2700, 51.4000, 0.72),
    ("Bridgend", -3.5769, 51.5042, 0.70),
    ("Llanelli", -4.1629, 51.6840, 0.68),
    ("Merthyr Tydfil", -3.3782, 51.7479, 0.66),
    ("Pontypridd", -3.3420, 51.6020, 0.65),
    ("Cwmbran", -3.0215, 51.6352, 0.65),
    ("Port Talbot", -3.7760, 51.5920, 0.64),
    ("Neath", -3.8060, 51.6600, 0.62),
    ("Rhondda / Tonypandy", -3.4520, 51.6220, 0.62),
    ("Bangor", -4.1293, 53.2274, 0.56),
    ("Rhyl", -3.4922, 53.3204, 0.56),
    ("Colwyn Bay", -3.7267, 53.2932, 0.55),
    ("Llandudno", -3.8276, 53.3241, 0.52),
    ("Caernarfon", -4.2741, 53.1394, 0.50),
    ("Aberystwyth", -4.0829, 52.4153, 0.50),
    ("Carmarthen", -4.3078, 51.8576, 0.50),
    ("Haverfordwest", -4.9697, 51.8017, 0.48),
    ("Milford Haven", -5.0350, 51.7120, 0.46),
    ("Prestatyn", -3.4052, 53.3326, 0.46),
    ("Flint / Connah's Quay", -3.0950, 53.2350, 0.46),
    ("Mold", -3.1390, 53.1670, 0.44),
    ("St Asaph", -3.4437, 53.2578, 0.44),
    ("Flint", -3.1331, 53.2450, 0.44),
    ("Llangollen", -3.1714, 52.9702, 0.44),
    ("Llangefni", -4.3106, 53.2557, 0.44),
    ("Amlwch", -4.3446, 53.4092, 0.44),
    ("Beaumaris", -4.0933, 53.2636, 0.44),
    ("Aberaeron", -4.2597, 52.2427, 0.44),
    ("Pembroke", -4.9163, 51.6746, 0.44),
    ("Ammanford", -3.9917, 51.7931, 0.44),
    ("Aberdare", -3.4465, 51.7131, 0.44),
    ("Caerphilly", -3.2180, 51.5742, 0.44),
    ("Ebbw Vale", -3.2089, 51.7782, 0.44),
    ("Newtown", -3.3141, 52.5132, 0.42),
    ("Holyhead", -4.6331, 53.3095, 0.42),
    ("Abergavenny", -3.0160, 51.8210, 0.42),
    ("Chepstow", -2.6740, 51.6410, 0.40),
    ("Brecon", -3.3910, 51.9465, 0.36),
    ("Llandrindod Wells", -3.3770, 52.2380, 0.34),
    ("Welshpool", -3.1450, 52.6620, 0.34),
    ("Conwy", -3.8295, 53.2801, 0.34),
    ("Abergele", -3.5820, 53.2880, 0.34),
    ("Porthmadog", -4.1325, 52.9295, 0.32),
    ("Pwllheli", -4.4148, 52.8882, 0.32),
    ("Monmouth", -2.7140, 51.8110, 0.32),
    ("Ruthin", -3.3120, 53.1120, 0.30),
    ("Denbigh", -3.4180, 53.1840, 0.30),
    ("Dolgellau", -3.8842, 52.7429, 0.28),
    ("Bala", -3.5915, 52.9095, 0.28),
    ("Llanidloes", -3.5415, 52.4488, 0.28),
    ("Cardigan", -4.6580, 52.0830, 0.28),
    ("Tenby", -4.7000, 51.6730, 0.28),
    ("Llandovery", -3.7985, 51.9920, 0.26),
    ("Lampeter", -4.0780, 52.1140, 0.26),
    ("Machynlleth", -3.8545, 52.5938, 0.26),
    ("Blaenau Ffestiniog", -3.9385, 52.9935, 0.26),
    ("Usk", -2.9050, 51.7020, 0.26),
    ("Builth Wells", -3.4020, 52.1510, 0.26),
    ("Fishguard", -4.9820, 51.9980, 0.25),
    ("Tywyn", -4.0840, 52.5870, 0.25),
    ("Barmouth", -4.0560, 52.7180, 0.25),
    ("Llanberis", -4.1292, 53.1128, 0.25),
    ("Betws-y-Coed", -3.8015, 53.0925, 0.24),
    ("Rhayader", -3.5138, 52.3005, 0.24),
    ("Hay-on-Wye", -3.1250, 52.0720, 0.24),
    ("Menai Bridge", -4.1645, 53.2266, 0.24),
    ("Llanfairpwll", -4.2054, 53.2248, 0.24),
    ("Bethesda", -4.0604, 53.1782, 0.24),
    ("Y Felinheli", -4.2073, 53.1846, 0.24),
    ("Beddgelert", -4.1029, 53.0117, 0.24),
    ("Capel Curig", -3.9136, 53.1056, 0.24),
    ("Llanrwst", -3.7946, 53.1378, 0.24),
    ("Llanfairfechan", -3.9776, 53.2528, 0.24),
    ("Penmaenmawr", -3.9209, 53.2683, 0.24),
    ("Criccieth", -4.2349, 52.9194, 0.24),
    ("Harlech", -4.1077, 52.8601, 0.24),
    ("Aberdyfi", -4.0462, 52.5446, 0.24),
    ("Corwen", -3.3728, 52.9806, 0.24),
    ("St Davids", -5.2660, 51.8812, 0.24),
    ("Saundersfoot", -4.7005, 51.7109, 0.24),
    ("Narberth", -4.7429, 51.7989, 0.24),
    ("Crickhowell", -3.1376, 51.8588, 0.24),
    ("Talgarth", -3.2314, 51.9955, 0.24),
    ("Sennybridge", -3.5698, 51.9462, 0.24),
    ("Llandeilo", -3.9949, 51.8832, 0.24),
    ("Nefyn", -4.5218, 52.9369, 0.24),
    ("Benllech", -4.2251, 53.3189, 0.24),
    ("Rhosneigr", -4.5177, 53.2300, 0.24),
    ("Valley", -4.5656, 53.2852, 0.24),
    ("Chirk", -3.0587, 52.9317, 0.24),
    ("Montgomery", -3.1489, 52.5618, 0.24),
    ("Cowbridge", -3.4484, 51.4622, 0.24),
    ("Porthcawl", -3.7020, 51.4809, 0.24),
    ("Mumbles", -3.9977, 51.5734, 0.24),
    ("Tregaron", -3.9362, 52.2195, 0.22),
    ("Abersoch", -4.4965, 52.8255, 0.22),
    ("Knighton", -3.0490, 52.3420, 0.22),
]


def build_traffic_and_population_features() -> List[Dict[str, Any]]:
    feats: List[Dict[str, Any]] = []

    # 1. Road-aligned multi-tier traffic corridors (green -> yellow -> orange -> red)
    for corr in WELSH_TRAFFIC_CORRIDORS:
        tier = int(corr["tier"])
        t_color, t_width, t_label = TRAFFIC_TIER_STYLE.get(tier, TRAFFIC_TIER_STYLE[2])
        line_geom = _meander_line(
            [(float(c[0]), float(c[1])) for c in corr["coords"]],
            steps_per_seg=8,
            jitter_deg=0.0045,
            seed=abs(hash(corr["id"])) % 100000,
        )
        g_dict = mapping(line_geom)
        g_dict["coordinates"] = round_coordinates(g_dict["coordinates"], 5)
        feats.append({
            "type": "Feature",
            "geometry": g_dict,
            "properties": {
                "id": corr["id"],
                "name": corr["name"],
                "category": "baseline",
                "categoryLabel": "ROAD TRAFFIC & CORRIDOR LOAD ZONE",
                "plainBadge": "PETROL STATION",
                "accentColor": t_color,
                "trafficTier": tier,
                "trafficColor": t_color,
                "trafficWidth": t_width,
                "threatWeight": 0.0,
                "primaryMetric": f"{t_label} | Road Corridor",
                "operationalAction": "Check Traffic Wales advisories and plan route/fuel contingencies.",
            },
        })

    # 2. Dense tiny light-purple dots amassing around Welsh cities, towns, and villages
    rng = random.Random(20261212)
    dot_idx = 1
    for s_name, slng, slat, weight in WELSH_SETTLEMENT_CENTERS:
        # Concentrated towns/cities get more dots with tighter core clustering + wider suburb/village scatter
        dot_count = int(round(18 + weight * 82))
        spread_deg = 0.018 + weight * 0.036
        for k in range(dot_count):
            # Bias toward centre so concentrated urban areas naturally amass into brighter, bigger zones
            u = (rng.random() ** 1.45) * spread_deg
            ang = rng.uniform(0.0, 2.0 * math.pi)
            dlon = math.cos(ang) * u * 1.45
            dlat = math.sin(ang) * u * 0.92
            lon = max(WALES_BBOX[0] + 0.02, min(WALES_BBOX[2] - 0.02, slng + dlon))
            lat = max(WALES_BBOX[1] + 0.02, min(WALES_BBOX[3] - 0.02, slat + dlat))
            if not is_on_wales_land(lon, lat):
                continue
            local_intensity = max(0.25, min(1.0, weight * (1.0 - (u / max(spread_deg, 1e-4)) * 0.55)))
            feats.append({
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [round(lon, 5), round(lat, 5)]},
                "properties": {
                    "id": f"POP_DOT_{dot_idx:05d}",
                    "name": f"{s_name} Settlement / Population Cluster",
                    "category": "baseline",
                    "categoryLabel": "POPULATION DENSITY & SETTLEMENT ZONE",
                    "featureKind": "population_dot",
                    "plainBadge": "POPULATION SETTLEMENT DOT",
                    "accentColor": "#D8B4FE",
                    "popWeight": round(local_intensity, 3),
                    "threatWeight": 0.0,
                    "primaryMetric": f"Settlement Concentration ({s_name})",
                    "operationalAction": "Static settlement & population reference (no live tracking).",
                },
            })
            dot_idx += 1

    return feats



def _dissolve_ring_features(
    raw_ring_entries: List[Tuple[Dict[str, Any], Any]],
    ring_name: str,
) -> List[Dict[str, Any]]:
    """
    Merges overlapping or nearby features with the same categoryLabel on `ring_name`
    into single coherent polygons with smoothed boundaries in EPSG:27700.
    """
    if not raw_ring_entries:
        return []

    by_label: Dict[str, List[Tuple[Dict[str, Any], Any]]] = {}
    for props, bng_geom in raw_ring_entries:
        if bng_geom is None or bng_geom.is_empty:
            continue
        lbl = str(props.get("categoryLabel") or "RESILIENCE ZONE")
        by_label.setdefault(lbl, []).append((props, bng_geom))

    wales_clip = box(*WALES_BBOX)
    merged_features: List[Dict[str, Any]] = []

    for lbl, items in by_label.items():
        joined_inputs = [
            g.buffer(160.0, resolution=24, cap_style="round", join_style="round")
            for _, g in items
        ]
        union_geom = unary_union(joined_inputs)
        if union_geom.is_empty:
            continue

        smoothed_bng = (
            union_geom.buffer(-110.0, resolution=24, cap_style="round", join_style="round")
            .buffer(55.0, resolution=24, cap_style="round", join_style="round")
            .simplify(tolerance=36.0, preserve_topology=True)
        )
        if smoothed_bng.is_empty:
            smoothed_bng = union_geom.simplify(tolerance=36.0, preserve_topology=True)

        wgs_geom = (
            gpd.GeoSeries([smoothed_bng], crs="EPSG:27700")
            .to_crs(epsg=4326)
            .iloc[0]
            .intersection(wales_clip)
        )
        if wgs_geom.is_empty:
            continue

        representative_props = dict(items[0][0])
        if len(items) > 1:
            names = [str(p.get("name", "")).strip() for p, _ in items if p.get("name")]
            unique_names = list(dict.fromkeys(names))
            representative_props["name"] = (
                unique_names[0]
                if len(unique_names) == 1
                else f"{lbl.title()} ({len(unique_names)} combined areas)"
            )
            max_weight = max(float(p.get("threatWeight") or 0.0) for p, _ in items)
            representative_props["threatWeight"] = max_weight

        g_dict = mapping(wgs_geom)
        g_dict["coordinates"] = round_coordinates(g_dict["coordinates"], 4)
        safe_slug = "".join(ch if ch.isalnum() else "_" for ch in lbl).strip("_").upper()
        representative_props["id"] = f"MERGED_{safe_slug}_{ring_name.upper()}"
        representative_props["cloudRing"] = ring_name
        merged_features.append({
            "type": "Feature",
            "geometry": g_dict,
            "properties": representative_props,
        })

    return merged_features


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

    for node in VERIFIED_RURAL_AND_INFRA_NODES + VERIFIED_OFFSHORE_SEA_NODES + VERIFIED_ACCIDENT_AND_CCTV_NODES:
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

    # Data-derived organic zones synthesized from verified Welsh hydrology, upland & coastal points
    derived_zones: List[Dict[str, Any]] = [
        {
            "id": "DERIVED_FLOOD_HYDRO_NORTH_MID",
            "name": "North & Mid-Wales River Basin Flood Envelope",
            "geom_type": "point",
            "coords": [-3.7960, 53.1385],
            "buffer_m": 2400.0,
            "category": "hazards",
            "categoryLabel": "FLOOD & HYDROLOGICAL CORRIDOR",
            "plainBadge": "FLOOD CORRIDOR",
            "accentColor": "#FF3B30",
            "threatWeight": 8.6,
            "plainSummary": "Organic river-basin flood envelope around Llanrwst / Conwy hydrological node.",
            "metric": "River Basin Flood Envelope | 2.4km",
            "action": "Monitor NRW river levels and use elevated upland roads in heavy rain.",
        },
        {
            "id": "DERIVED_CRAG_ERYRI_UPLAND_CLUSTER",
            "name": "Eryri High Crag & Scree Terrain Envelope",
            "geom_type": "point",
            "coords": [-4.0763, 53.0685],
            "buffer_m": 2600.0,
            "category": "hazards",
            "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
            "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
            "accentColor": "#F97316",
            "threatWeight": 8.5,
            "plainSummary": "Organic upland crag and steep-slope terrain zone around Yr Wyddfa massif.",
            "metric": "Highland Crag & Scree Terrain | 2.6km",
            "action": "Assess wind, cloud, and rock/ice conditions before steep ridge travel.",
        },
        {
            "id": "DERIVED_AQUIFER_TEIFI_CEREDIGION",
            "name": "Teifi & Ceredigion Groundwater / Spring Catchment",
            "geom_type": "point",
            "coords": [-3.9362, 52.2195],
            "buffer_m": 5200.0,
            "category": "resupply",
            "categoryLabel": "GROUNDWATER AQUIFER & CATCHMENT",
            "plainBadge": "NATURAL WATER SPRING",
            "accentColor": "#00E5FF",
            "threatWeight": 0.0,
            "plainSummary": "Organic groundwater and spring catchment zone across the upper Teifi / Cors Caron basin.",
            "metric": "Groundwater & Spring Catchment | Boil 60s",
            "action": "Filter with 0.1-micron filter or boil at a rolling boil for 60s.",
        },
        {
            "id": "DERIVED_CROW_CAMBRIAN_MOORLAND",
            "name": "Cambrian & Elenydd Open Access Moorland Zone",
            "geom_type": "point",
            "coords": [-3.6350, 52.2950],
            "buffer_m": 5500.0,
            "category": "baseline",
            "categoryLabel": "CROW OPEN ACCESS LAND",
            "plainBadge": "EMERGENCY WEATHER SHELTER",
            "accentColor": "#A3E635",
            "threatWeight": 0.0,
            "plainSummary": "Organic CRoW open access upland/moorland zone across Mid-Wales.",
            "metric": "CRoW Open Access Moorland | 5.5km",
            "action": "Follow open-access guidance, respect livestock/ground-nesting birds, and carry offline maps.",
        },
    ]

    features.extend(build_traffic_and_population_features())
    halo_raw: List[Tuple[Dict[str, Any], Any]] = []
    mid_raw: List[Tuple[Dict[str, Any], Any]] = []
    core_raw: List[Tuple[Dict[str, Any], Any]] = []

    for zone in THREAT_CLOUD_ZONES + EXTRA_MODERATE_AND_INFO_ZONES + derived_zones:
        if zone.get("categoryLabel") in (
            "ROAD TRAFFIC & CORRIDOR LOAD ZONE",
            "POPULATION DENSITY & SETTLEMENT ZONE",
        ):
            continue
        geom = (
            Point(zone["coords"])
            if zone.get("geom_type") == "point"
            else LineString(zone["coords"])
        )
        buf = float(zone["buffer_m"])
        base_props = {
            "id": zone["id"],
            "name": zone["name"],
            "category": zone.get("category") or zone.get("resilienceCategory") or "hazards",
            "plainBadge": zone.get("plainBadge") or zone.get("badge") or "HAZARD ICON",
            "plainSummary": zone.get("plainSummary") or zone.get("summary") or f"{zone.get('name', 'Resilience Zone')} ({zone.get('categoryLabel', 'ZONE')}).",
            "categoryLabel": zone.get("categoryLabel") or zone.get("label") or "RESILIENCE ZONE",
            "accentColor": zone.get("accentColor") or zone.get("color") or "#FFB800",
            "threatWeight": float(zone.get("threatWeight") if zone.get("threatWeight") is not None else (zone.get("weight") or 0.0)),
            "primaryMetric": zone.get("metric") or zone.get("primaryMetric") or f"Buffer {buf:.0f}m",
            "operationalAction": zone.get("action") or zone.get("operationalAction") or "Observe local conditions and statutory civil protection guidance.",
        }
        ring_feats = make_three_ring_cloud_polygons(
            geom,
            core_buffer_m=buf,
            mid_extra_m=buf * 0.28,
            halo_extra_m=buf * 0.60,
            base_props=base_props,
        )
        for rf in ring_feats:
            r_name = rf.get("properties", {}).get("cloudRing")
            r_bng = (
                gpd.GeoDataFrame([{"geometry": __import__("shapely.geometry", fromlist=["shape"]).shape(rf["geometry"])}], crs="EPSG:4326")
                .to_crs(epsg=27700)
                .geometry.iloc[0]
            )
            if r_name == "halo":
                halo_raw.append((dict(rf["properties"]), r_bng))
            elif r_name == "mid":
                mid_raw.append((dict(rf["properties"]), r_bng))
            else:
                core_raw.append((dict(rf["properties"]), r_bng))

    features.extend(_dissolve_ring_features(halo_raw, "halo"))
    features.extend(_dissolve_ring_features(mid_raw, "mid"))
    features.extend(_dissolve_ring_features(core_raw, "core"))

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
        for f in feats:
            if isinstance(f, dict) and f.get("geometry", {}).get("type") == "Point":
                if is_valid_point_placement(f):
                    valid_pts.append(f)
        return valid_pts
    except Exception:
        return []


def main() -> None:
    baseline = build_baseline_features()
    live_osm = harvest_live_overpass()
    if not live_osm:
        live_osm = harvest_live_pbf()

    existing_pts = existing_point_features(OUTPUT_FILE)
    rural_pts = build_rural_and_regional_points()

    merged_pts: Dict[str, Dict[str, Any]] = {
        str(f.get("properties", {}).get("id", f"existing_{i}")): f
        for i, f in enumerate(existing_pts)
    }
    for i, f in enumerate(rural_pts):
        merged_pts[str(f.get("properties", {}).get("id", f"rural_{i}"))] = f
    for i, f in enumerate(live_osm):
        merged_pts[str(f.get("properties", {}).get("id", f"live_{i}"))] = f

    point_features = list(merged_pts.values())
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
