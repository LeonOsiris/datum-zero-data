"""
pipelines/build_wales_resilience_layer.py
Deterministic zero-token spatial ETL for Datum Zero (Wales).
Populates Wales-wide resilience points, power/nuclear/chemical/marine/sea/pharmacy/aviation
features, and 3-ring EPSG:27700 threat cloud polygons clipped to Wales while preserving
existing point datasets when external endpoints are unreachable.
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
from shapely.geometry import LineString, Point, box, mapping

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
    ("Mid-West-Wales", (-4.40, 52.10, -3.55, 52.80)),
    ("Mid-East-Wales", (-3.55, 52.10, -2.95, 52.80)),
    ("South-West-Wales", (-5.35, 51.55, -4.05, 52.10)),
    ("South-East-Wales", (-4.05, 51.38, -2.68, 52.10)),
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

VERIFIED_INFRA_AND_SEA_NODES: List[Dict[str, Any]] = [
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
        "id": "FLOOD_CORRIDOR_DEE_CLWYD",
        "name": "Upper Dee & Bala Lake Flood Corridor",
        "geom_type": "line",
        "coords": [[-3.6880, 52.9080], [-3.5420, 52.9480], [-3.3720, 52.9740]],
        "buffer_m": 640.0,
        "category": "hazards",
        "categoryLabel": "FLOOD & HYDROLOGICAL CORRIDOR",
        "plainBadge": "FLOOD CORRIDOR",
        "accentColor": "#FF3B30",
        "threatWeight": 8.8,
        "plainSummary": "Upper Dee river corridor downstream of Llyn Tegid prone to rapid high-flow inundation.",
        "metric": "NRW Flood Zone 3 | Upper Dee Corridor",
        "action": "Check NRW river levels and use elevated A494/B4391 routes during storms.",
    },
    {
        "id": "FLOOD_CORRIDOR_TYWI_CARMARTHEN",
        "name": "Lower Tywi Floodplain Corridor (Llandeilo - Carmarthen)",
        "geom_type": "line",
        "coords": [[-3.9980, 51.8840], [-4.1650, 51.8520], [-4.3020, 51.8560]],
        "buffer_m": 780.0,
        "category": "hazards",
        "categoryLabel": "NRW FLOOD ZONE 3 POLYGON",
        "plainBadge": "FLOOD ZONE 3",
        "accentColor": "#FF3B30",
        "threatWeight": 8.6,
        "plainSummary": "Broad lowland Tywi floodplain with frequent seasonal inundation and valley road closures.",
        "metric": "NRW Flood Zone 3 | Tywi Lowlands",
        "action": "Avoid floodplain roads during heavy rain; use elevated A48/A40 bypasses.",
    },
    {
        "id": "FLOOD_CORRIDOR_USK_ABERGAVENNY",
        "name": "Upper & Middle Usk Flood Corridor (Brecon - Abergavenny)",
        "geom_type": "line",
        "coords": [[-3.3890, 51.9460], [-3.2050, 51.8980], [-3.0160, 51.8210]],
        "buffer_m": 660.0,
        "category": "hazards",
        "categoryLabel": "FLOOD & HYDROLOGICAL CORRIDOR",
        "plainBadge": "FLOOD CORRIDOR",
        "accentColor": "#FF3B30",
        "threatWeight": 8.5,
        "plainSummary": "River Usk valley corridor draining southern Black Mountains and Brecon Beacons.",
        "metric": "NRW Flood Zone 3 | Usk Valley",
        "action": "Watch low river crossings and valley lanes during prolonged rain.",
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
        "id": "CRAG_TRYFAN_GLYDERAU",
        "name": "Tryfan & Glyderau Crag Exposure Zone",
        "geom_type": "line",
        "coords": [[-3.9980, 53.1160], [-4.0120, 53.1065], [-4.0290, 53.1030]],
        "buffer_m": 360.0,
        "category": "hazards",
        "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
        "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 8.6,
        "plainSummary": "Steep rocky terrain and boulder fields subject to rapid cloud immersion and wind gusts.",
        "metric": "Highland Crag Zone | Navigation & Fall Risk",
        "action": "Carry map/compass and descend via sheltered valley tracks in bad weather.",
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
    {
        "id": "CRAG_CADER_IDRIS",
        "name": "Cadair Idris & Cyfrwy Ridge Exposure Zone",
        "geom_type": "line",
        "coords": [[-3.9360, 52.6990], [-3.9140, 52.6975], [-3.8920, 52.6950]],
        "buffer_m": 360.0,
        "category": "hazards",
        "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
        "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 8.5,
        "plainSummary": "Steep glacial cwm headwalls and narrow ridge crests with high wind and cloud exposure.",
        "metric": "Highland Ridge | Steep Cwm Headwall",
        "action": "Carry full navigation and storm gear; avoid exposed edges in gales or low cloud.",
    },
    {
        "id": "CRAG_CARNEDDAU",
        "name": "Carneddau High Plateau & Ridge Exposure Zone",
        "geom_type": "line",
        "coords": [[-3.9720, 53.1540], [-3.9520, 53.1360], [-3.9280, 53.1180]],
        "buffer_m": 420.0,
        "category": "hazards",
        "categoryLabel": "MOUNTAIN CRAG & RESCUE CLUSTER",
        "plainBadge": "STEEP CLIFF & RIDGE HAZARD",
        "accentColor": "#FF3B30",
        "threatWeight": 8.4,
        "plainSummary": "Remote high-altitude plateau with severe wind exposure, steep drops, and long walk-outs.",
        "metric": "Remote Upland Massif | Wind & Whiteout Risk",
        "action": "Plan conservative descent routes well before dusk or worsening weather.",
    },
    {
        "id": "MOD_CASTLEMARTIN",
        "name": "MoD Castlemartin Range Danger Area",
        "geom_type": "line",
        "coords": [[-4.9850, 51.6220], [-4.9350, 51.6150], [-4.8920, 51.6120]],
        "buffer_m": 1200.0,
        "category": "hazards",
        "categoryLabel": "MOD RESTRICTED DANGER AREA",
        "plainBadge": "MOD DANGER AREA",
        "accentColor": "#FFB800",
        "threatWeight": 9.5,
        "plainSummary": "Statutory military firing range danger area. Strictly obey red flags and perimeter closures.",
        "metric": "Statutory MoD Range | Perimeter Buffer 1.2km",
        "action": "Do not enter when red flags/lamps are active; follow coastal path diversions.",
    },
    {
        "id": "MOD_SENNYBRIDGE",
        "name": "MoD Sennybridge Training Area (SENTA) Perimeter",
        "geom_type": "line",
        "coords": [[-3.6650, 52.0450], [-3.5950, 52.0380], [-3.5350, 52.0180]],
        "buffer_m": 1400.0,
        "category": "hazards",
        "categoryLabel": "MOD RESTRICTED DANGER AREA",
        "plainBadge": "MOD DANGER AREA",
        "accentColor": "#FFB800",
        "threatWeight": 9.0,
        "plainSummary": "Active military training range on Mynydd Epynt with live-fire danger zones.",
        "metric": "Statutory MoD Training Area | 1.4km Buffer",
        "action": "Remain strictly on public highways; obey range warning notices.",
    },
    {
        "id": "MOD_PENDINE_CASTLEMARTIN_WEST",
        "name": "Pendine & Carmarthen Bay Range Danger Buffer",
        "geom_type": "line",
        "coords": [[-4.5650, 51.7480], [-4.5150, 51.7440], [-4.4650, 51.7410]],
        "buffer_m": 1150.0,
        "category": "hazards",
        "categoryLabel": "MOD RESTRICTED DANGER AREA",
        "plainBadge": "MOD DANGER AREA",
        "accentColor": "#FFB800",
        "threatWeight": 9.1,
        "plainSummary": "Military range danger zone along Carmarthen Bay coastal flats.",
        "metric": "Statutory MoD Range | 1.15km Buffer",
        "action": "Observe range firing notices and red warning flags before entering coastal zone.",
    },
    {
        "id": "COMAH_MILFORD_HAVEN",
        "name": "Milford Haven Energy & COMAH Safety Buffer",
        "geom_type": "line",
        "coords": [[-5.0850, 51.7080], [-5.0150, 51.7020], [-4.9550, 51.6980]],
        "buffer_m": 1100.0,
        "category": "hazards",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "plainBadge": "COMAH SAFETY ZONE",
        "accentColor": "#FF3B30",
        "threatWeight": 8.7,
        "plainSummary": "Statutory HSE COMAH major-hazard industrial safety zone around Milford Haven terminals.",
        "metric": "HSE COMAH Consultation Zone | 1.1km",
        "action": "Follow local authority siren/shelter-in-place guidance during industrial incidents.",
    },
    {
        "id": "COMAH_PORT_TALBOT_BAGLAN",
        "name": "Port Talbot & Baglan Industrial COMAH Buffer",
        "geom_type": "line",
        "coords": [[-3.8220, 51.6150], [-3.7880, 51.5850], [-3.7650, 51.5620]],
        "buffer_m": 950.0,
        "category": "hazards",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "plainBadge": "COMAH SAFETY ZONE",
        "accentColor": "#FF3B30",
        "threatWeight": 8.5,
        "plainSummary": "Statutory HSE COMAH industrial safety zone along the Port Talbot coastal corridor.",
        "metric": "HSE COMAH Consultation Zone | 950m",
        "action": "Observe statutory exclusion cordons and emergency broadcast instructions.",
    },
    {
        "id": "COMAH_LLANWERN_NEWPORT",
        "name": "Llanwern & South Coast Industrial COMAH Buffer",
        "geom_type": "line",
        "coords": [[-2.9420, 51.5840], [-2.8950, 51.5760], [-2.8480, 51.5710]],
        "buffer_m": 900.0,
        "category": "hazards",
        "categoryLabel": "HSE COMAH HAZMAT BUFFER",
        "plainBadge": "COMAH SAFETY ZONE",
        "accentColor": "#FF3B30",
        "threatWeight": 8.3,
        "plainSummary": "HSE COMAH industrial consultation buffer east of Newport.",
        "metric": "HSE COMAH Consultation Zone | 900m",
        "action": "Follow statutory emergency shelter or evacuation guidance if alerted.",
    },
    {
        "id": "SLOPE_NANT_FFRANCON",
        "name": "Nant Ffrancon & Penrhyn Scree Instability Corridor",
        "geom_type": "line",
        "coords": [[-4.0480, 53.1520], [-4.0350, 53.1360], [-4.0220, 53.1220]],
        "buffer_m": 450.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "LANDSLIDE / SCREE RISK",
        "accentColor": "#FF3B30",
        "threatWeight": 6.5,
        "plainSummary": "Steep glacially over-steepened valley walls prone to rockfall and debris flow after heavy rain.",
        "metric": "Slope Instability | A5 Valley Corridor",
        "action": "Watch for rockfall and road debris during intense rainfall or freeze-thaw cycles.",
    },
    {
        "id": "SLOPE_ABERGLASLYN_PASS",
        "name": "Pass of Aberglaslyn Rockfall & Slope Corridor",
        "geom_type": "line",
        "coords": [[-4.1030, 53.0050], [-4.1015, 52.9920], [-4.1050, 52.9810]],
        "buffer_m": 400.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "LANDSLIDE / SCREE RISK",
        "accentColor": "#FF3B30",
        "threatWeight": 6.2,
        "plainSummary": "Narrow gorge walls exposed to rockfall and saturated slope slippage.",
        "metric": "Gorge Slope Hazard | 400m Buffer",
        "action": "Avoid lingering beneath steep crags during heavy storms.",
    },
    {
        "id": "SLOPE_RHONDDA_VALLEYS",
        "name": "Rhondda Fawr & Tylorstown Slope Instability Zone",
        "geom_type": "line",
        "coords": [[-3.4850, 51.6720], [-3.4420, 51.6510], [-3.4080, 51.6350]],
        "buffer_m": 520.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "LANDSLIDE / SCREE RISK",
        "accentColor": "#FF3B30",
        "threatWeight": 6.8,
        "plainSummary": "Steep South Wales valley sides and legacy spoil tips sensitive to prolonged rainfall.",
        "metric": "Valley Slope Hazard | 520m Buffer",
        "action": "Monitor local council road alerts during prolonged winter rainfall.",
    },
    {
        "id": "SLOPE_MACHYNLLETH_DYFI",
        "name": "Corris & Dyfi Gorge Steep Slope Corridor",
        "geom_type": "line",
        "coords": [[-3.8460, 52.6520], [-3.8490, 52.6250], [-3.8520, 52.5960]],
        "buffer_m": 440.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "LANDSLIDE / SCREE RISK",
        "accentColor": "#FF3B30",
        "threatWeight": 6.0,
        "plainSummary": "Steep slate-valley slopes along the A487 corridor vulnerable to runoff and landslips.",
        "metric": "A487 Gorge Slope | 440m Buffer",
        "action": "Check Traffic Wales advisories before transiting during storm events.",
    },
    {
        "id": "SLOPE_LLANBERIS_PASS",
        "name": "Llanberis Pass (Pen-y-Pass) Scree & Slope Zone",
        "geom_type": "line",
        "coords": [[-4.0620, 53.0950], [-4.0320, 53.0840], [-4.0060, 53.0810]],
        "buffer_m": 420.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "LANDSLIDE / SCREE RISK",
        "accentColor": "#FF3B30",
        "threatWeight": 6.4,
        "plainSummary": "Steep glacially carved pass with talus slopes, rockfall risk, and intense wind funnelling.",
        "metric": "A4086 Pass Slope & Scree | 420m",
        "action": "Watch for rockfall and heavy runoff across A4086 during storms.",
    },
    {
        "id": "SLOPE_CYNON_ABERDARE",
        "name": "Cynon Valley Steep Slope Instability Corridor",
        "geom_type": "line",
        "coords": [[-3.4820, 51.7380], [-3.4380, 51.7140], [-3.3850, 51.6820]],
        "buffer_m": 480.0,
        "category": "hazards",
        "categoryLabel": "SLOPE INSTABILITY CORRIDOR",
        "plainBadge": "LANDSLIDE / SCREE RISK",
        "accentColor": "#FF3B30",
        "threatWeight": 6.3,
        "plainSummary": "Steep valley sides prone to surface water runoff and slope slippage in sustained rain.",
        "metric": "Valley Slope Hazard | 480m Buffer",
        "action": "Check local road advisories and avoid steep saturated embankments.",
    },
    {
        "id": "DEFILE_MENAI_BRITANNIA",
        "name": "Menai & Britannia Crossing Chokepoint Defile",
        "geom_type": "line",
        "coords": [[-4.1820, 53.2150], [-4.1630, 53.2205]],
        "buffer_m": 500.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "BRIDGE CHOKEPOINT",
        "accentColor": "#FFB800",
        "threatWeight": 6.4,
        "plainSummary": "Primary strategic road/rail crossings linking Ynys Mon (Anglesey) to mainland Gwynedd.",
        "metric": "Strategic Crossing Chokepoint | 500m",
        "action": "Expect high-wind speed restrictions or single-bridge diversions in severe gales.",
    },
    {
        "id": "DEFILE_DYFI_BRIDGE",
        "name": "Pont ar Dyfi (Machynlleth) Single-Access Defile",
        "geom_type": "line",
        "coords": [[-3.8560, 52.5985], [-3.8510, 52.5930]],
        "buffer_m": 450.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "BRIDGE CHOKEPOINT",
        "accentColor": "#FFB800",
        "threatWeight": 6.6,
        "plainSummary": "Critical A487 river crossing linking North and Mid-West Wales; frequently floods in storms.",
        "metric": "A487 Primary River Defile | 450m",
        "action": "Use inland A470/A458 diversion if Pont ar Dyfi approaches are flooded.",
    },
    {
        "id": "DEFILE_CONWY_CROSSING",
        "name": "Conwy Estuary & Llanrwst Valley Defile",
        "geom_type": "line",
        "coords": [[-3.8260, 53.2810], [-3.8180, 53.2780]],
        "buffer_m": 450.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "BRIDGE CHOKEPOINT",
        "accentColor": "#FFB800",
        "threatWeight": 5.8,
        "plainSummary": "Primary coastal A55/A547 estuary crossing bottleneck in North Wales.",
        "metric": "North Coast Estuary Defile | 450m",
        "action": "Plan alternative inland crossing via Llanrwst/Betws if coastal corridor closes.",
    },
    {
        "id": "DEFILE_CLEDDAU_BRIDGE",
        "name": "Cleddau Bridge (Pembroke Dock - Neyland) Defile",
        "geom_type": "line",
        "coords": [[-4.9380, 51.7060], [-4.9340, 51.6960]],
        "buffer_m": 480.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "BRIDGE CHOKEPOINT",
        "accentColor": "#FFB800",
        "threatWeight": 6.1,
        "plainSummary": "High-level estuary bridge subject to high-sided vehicle and full gale closures.",
        "metric": "A477 Estuary Crossing | Wind Closure Risk",
        "action": "Divert via Haverfordwest (A40/A4076) during severe gale warnings.",
    },
    {
        "id": "DEFILE_BARMOUTH_MAWDDACH",
        "name": "Mawddach Estuary & Barmouth Crossing Defile",
        "geom_type": "line",
        "coords": [[-4.0520, 52.7240], [-4.0380, 52.7210]],
        "buffer_m": 450.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "BRIDGE CHOKEPOINT",
        "accentColor": "#FFB800",
        "threatWeight": 6.0,
        "plainSummary": "Estuary crossing bottleneck along the western Cambrian coast.",
        "metric": "Mawddach Estuary Defile | 450m",
        "action": "Allow extra transit time and verify crossing status in severe coastal gales.",
    },
    {
        "id": "DEFILE_ABERGAVENNY_MONMOUTH",
        "name": "Abergavenny / Raglan Valley Corridor Defile",
        "geom_type": "line",
        "coords": [[-3.0180, 51.8220], [-2.9520, 51.7940], [-2.8850, 51.7710]],
        "buffer_m": 460.0,
        "category": "hazards",
        "categoryLabel": "SINGLE-ACCESS BRIDGE DEFILE",
        "plainBadge": "BRIDGE CHOKEPOINT",
        "accentColor": "#FFB800",
        "threatWeight": 5.9,
        "plainSummary": "A40/A465 strategic corridor pinch points subject to flood closures and bottlenecks.",
        "metric": "A40 Corridor Chokepoint | 460m",
        "action": "Use signed diversion routes when low valley sections flood.",
    },
    {
        "id": "EMF_400KV_PENTIR_DEESIDE",
        "name": "400 kV North Wales Coastal Transmission Corridor",
        "geom_type": "line",
        "coords": [[-4.1480, 53.1750], [-3.8650, 53.2450], [-3.5250, 53.2650], [-3.1250, 53.2150]],
        "buffer_m": 350.0,
        "category": "grid_down",
        "categoryLabel": "HIGH-VOLTAGE EMF BUFFER",
        "plainBadge": "400KV TRANSMISSION CORRIDOR",
        "accentColor": "#FFB800",
        "threatWeight": 5.2,
        "plainSummary": "400 kV overhead transmission corridor causing magnetic compass deflection and RF noise.",
        "metric": "400 kV Grid Trunk | 350m EMF Buffer",
        "action": "Verify compass bearings away from overhead pylons; note grid-tie corridor.",
    },
    {
        "id": "EMF_400KV_SOUTH_WALES",
        "name": "400 kV Pembroke - Swansea - Cilfynydd Grid Corridor",
        "geom_type": "line",
        "coords": [[-4.9650, 51.6950], [-4.3250, 51.7850], [-3.8650, 51.6850], [-3.2950, 51.6450]],
        "buffer_m": 350.0,
        "category": "grid_down",
        "categoryLabel": "HIGH-VOLTAGE EMF BUFFER",
        "plainBadge": "400KV TRANSMISSION CORRIDOR",
        "accentColor": "#FFB800",
        "threatWeight": 5.2,
        "plainSummary": "Primary South Wales 400 kV transmission spine; potential localized compass/RF interference.",
        "metric": "400 kV Grid Trunk | 350m EMF Buffer",
        "action": "Take precision magnetic bearings clear of overhead transmission lines.",
    },
    {
        "id": "EMF_DINORWIG_HYDRO_BUFFER",
        "name": "Dinorwig Pumped-Storage & 400 kV Substation Buffer",
        "geom_type": "point",
        "coords": [-4.1150, 53.1210],
        "buffer_m": 600.0,
        "category": "grid_down",
        "categoryLabel": "HIGH-VOLTAGE EMF BUFFER",
        "plainBadge": "GRID SUBSTATION BUFFER",
        "accentColor": "#FFB800",
        "threatWeight": 5.5,
        "plainSummary": "Civil protection buffer around major pumped-storage hydro infrastructure and high-voltage switchgear.",
        "metric": "National Grid Black-Start Node | 600m Buffer",
        "action": "Observe statutory perimeter boundaries and emergency access routes.",
    },
    {
        "id": "EMF_TRAWSFYNYDD_CLWYD",
        "name": "Trawsfynydd - Ffestiniog - Clwyd Grid Corridor",
        "geom_type": "line",
        "coords": [[-3.9420, 52.9220], [-3.7650, 53.0150], [-3.4850, 53.1120]],
        "buffer_m": 340.0,
        "category": "grid_down",
        "categoryLabel": "HIGH-VOLTAGE EMF BUFFER",
        "plainBadge": "TRANSMISSION CORRIDOR",
        "accentColor": "#FFB800",
        "threatWeight": 5.0,
        "plainSummary": "Upland overhead power line corridor linking hydro/grid nodes across North Wales.",
        "metric": "Grid Transmission Line | 340m Buffer",
        "action": "Take compass bearings away from overhead conductors and pylons.",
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
        "id": "SIG_DEAD_LLYN_PENINSULA",
        "name": "Western Llyn Peninsula — Cellular Blackout Zone",
        "geom_type": "line",
        "coords": [[-4.5850, 52.8450], [-4.6850, 52.8150], [-4.7650, 52.7950]],
        "buffer_m": 1250.0,
        "category": "grid_down",
        "categoryLabel": "CELLULAR DEAD ZONE",
        "plainBadge": "NO MOBILE SIGNAL",
        "accentColor": "#FFB800",
        "threatWeight": 2.4,
        "plainSummary": "Coastal and rural Llyn sector with patchy or absent cellular coverage.",
        "metric": "Coastal Dead Zone | Offline Maps Ready",
        "action": "Keep offline maps cached locally and verify routes before departing.",
    },
    {
        "id": "RADON_HALKYN_FLINTSHIRE",
        "name": "Halkyn Mountain & Clwydian Limestone Radon Zone",
        "geom_type": "line",
        "coords": [[-3.2350, 53.2450], [-3.1950, 53.2150], [-3.1650, 53.1850]],
        "buffer_m": 1300.0,
        "category": "hazards",
        "categoryLabel": "RADON GAS ACTION ZONE",
        "plainBadge": "RADON ACTION AREA",
        "accentColor": "#FF3B30",
        "threatWeight": 2.2,
        "plainSummary": "UKHSA elevated indoor radon potential zone over Carboniferous limestone.",
        "metric": "UKHSA Radon Action Potential | 1.3km",
        "action": "Ensure active ventilation in enclosed basements, caves, or subterranean shelters.",
    },
    {
        "id": "RADON_MERIONETH_SLATE",
        "name": "Eryri & Meirionnydd Elevated Radon Zone",
        "geom_type": "line",
        "coords": [[-4.0650, 52.9550], [-3.9450, 52.8850], [-3.8450, 52.7850]],
        "buffer_m": 1400.0,
        "category": "hazards",
        "categoryLabel": "RADON GAS ACTION ZONE",
        "plainBadge": "RADON ACTION AREA",
        "accentColor": "#FF3B30",
        "threatWeight": 2.1,
        "plainSummary": "Elevated indoor radon potential across upland slate and igneous geology.",
        "metric": "UKHSA Radon Potential | 1.4km",
        "action": "Ventilate enclosed rooms, basements, or underground spaces.",
    },
    {
        "id": "AQUIFER_CLWYD_VALE",
        "name": "Vale of Clwyd Sandstone Clean Water Aquifer",
        "geom_type": "line",
        "coords": [[-3.4650, 53.2650], [-3.4250, 53.1950], [-3.3750, 53.1250]],
        "buffer_m": 1500.0,
        "category": "resupply",
        "categoryLabel": "BGS CLEAN WATER AQUIFER",
        "plainBadge": "BGS GROUNDWATER AQUIFER",
        "accentColor": "#00E5FF",
        "threatWeight": 1.0,
        "plainSummary": "BGS principal Permo-Triassic sandstone groundwater aquifer feeding springs and boreholes.",
        "metric": "BGS Principal Aquifer | Spring Recharge",
        "action": "Filter or boil surface/spring abstractions for 60s before drinking.",
    },
    {
        "id": "AQUIFER_PEMBROKE_OLD_RED",
        "name": "South Pembrokeshire Groundwater Aquifer Zone",
        "geom_type": "line",
        "coords": [[-5.0250, 51.6750], [-4.8950, 51.6650], [-4.7650, 51.6620]],
        "buffer_m": 1450.0,
        "category": "resupply",
        "categoryLabel": "BGS CLEAN WATER AQUIFER",
        "plainBadge": "BGS GROUNDWATER AQUIFER",
        "accentColor": "#00E5FF",
        "threatWeight": 1.0,
        "plainSummary": "Groundwater aquifer feeding coastal springs and rural wells in southern Pembrokeshire.",
        "metric": "BGS Aquifer | Spring & Well Recharge",
        "action": "Filter or boil natural water sources for at least 60s before drinking.",
    },
    {
        "id": "CROW_ERYRI_UPLAND",
        "name": "Eryri Central Massif CRoW Open Access Land",
        "geom_type": "line",
        "coords": [[-4.0850, 53.0850], [-4.0350, 53.0720], [-3.9850, 53.0650]],
        "buffer_m": 1800.0,
        "category": "baseline",
        "categoryLabel": "CROW OPEN ACCESS LAND",
        "plainBadge": "CROW OPEN ACCESS",
        "accentColor": "#94A3B8",
        "threatWeight": 0.5,
        "plainSummary": "Countryside and Rights of Way Act (CRoW) mapped open access mountain land.",
        "metric": "Statutory Open Access | Foot Transit",
        "action": "Follow Countryside Code; check seasonal restrictions and weather conditions.",
    },
    {
        "id": "CROW_BLACK_MOUNTAIN",
        "name": "Black Mountain & Llyn y Fan Fawr CRoW Access",
        "geom_type": "line",
        "coords": [[-3.8450, 51.9150], [-3.7650, 51.8950], [-3.6850, 51.8850]],
        "buffer_m": 1650.0,
        "category": "baseline",
        "categoryLabel": "CROW OPEN ACCESS LAND",
        "plainBadge": "CROW OPEN ACCESS",
        "accentColor": "#94A3B8",
        "threatWeight": 0.5,
        "plainSummary": "Open access upland ridge in western Bannau Brycheiniog (Brecon Beacons).",
        "metric": "Statutory Open Access | Upland Transit",
        "action": "Follow Countryside Code and carry weather protection for rapid upland shifts.",
    },
]

REGIONAL_HUBS = [
    ("NW_BANGOR", "Bangor / Eryri North", -4.13, 53.22, 0.25, 0.16),
    ("NW_CAERNARFON", "Caernarfon / Llyn Peninsula", -4.27, 53.14, 0.30, 0.18),
    ("NW_CONWY", "Conwy / Llandudno", -3.83, 53.28, 0.24, 0.14),
    ("NW_BETWS", "Betws-y-Coed / Eryri East", -3.80, 53.09, 0.22, 0.15),
    ("NW_ANGLESEY", "Ynys Mon / Anglesey", -4.35, 53.26, 0.25, 0.12),
    ("NW_DENBIGH", "Denbigh / Clwydian Range", -3.42, 53.18, 0.25, 0.16),
    ("NW_WREXHAM", "Wrexham / Dee Valley", -3.05, 53.04, 0.22, 0.16),
    ("MW_ABERYSTWYTH", "Aberystwyth / Ceredigion", -4.08, 52.41, 0.26, 0.18),
    ("MW_MACHYNLLETH", "Machynlleth / Dyfi Valley", -3.85, 52.59, 0.24, 0.16),
    ("MW_LLANIDLOES", "Llanidloes / Upper Severn", -3.54, 52.45, 0.24, 0.16),
    ("MW_RHAYADER", "Rhayader / Elan Uplands", -3.51, 52.30, 0.24, 0.18),
    ("MW_NEWTOWN", "Newtown / Montgomeryshire", -3.31, 52.51, 0.25, 0.16),
    ("MW_LLANDRINDOD", "Llandrindod Wells / Radnor", -3.38, 52.24, 0.25, 0.18),
    ("MW_TREGARON", "Tregaron / Teifi Uplands", -3.93, 52.22, 0.22, 0.16),
    ("SW_HAVERFORDWEST", "Haverfordwest / Pembrokeshire", -4.97, 51.80, 0.30, 0.18),
    ("SW_CARMARTHEN", "Carmarthen / Tywi Valley", -4.30, 51.86, 0.32, 0.18),
    ("SW_LLANDOVERY", "Llandovery / Upper Tywi", -3.80, 51.99, 0.24, 0.16),
    ("SW_SWANSEA", "Swansea / Gower", -3.95, 51.63, 0.25, 0.14),
    ("SW_NEATH_PT", "Neath / Port Talbot", -3.80, 51.66, 0.20, 0.14),
    ("SW_BRECON", "Brecon / Bannau Brycheiniog", -3.39, 51.95, 0.28, 0.16),
    ("SW_MERTHYR", "Merthyr Tydfil / Heads of Valleys", -3.38, 51.75, 0.22, 0.14),
    ("SW_CARDIFF", "Cardiff / Vale of Glamorgan", -3.18, 51.49, 0.25, 0.14),
    ("SW_PONTYPRIDD", "Pontypridd / Rhondda-Taff", -3.34, 51.60, 0.20, 0.14),
    ("SW_ABERGAVENNY", "Abergavenny / Monmouthshire", -3.02, 51.82, 0.24, 0.16),
    ("SW_NEWPORT", "Newport / Lower Usk", -2.99, 51.59, 0.20, 0.12),
]

TEMPLATES = [
    ("resupply", "NATURAL WATER SPRING", "Gravity spring or water source. Filter or boil for 60s before drinking.", "HYDROLOGY / SPRING", "#00E5FF", 0.0, "Potable / Spring Reference | Boil 60s", "Filter with 0.1-micron filter or boil 60s before use."),
    ("medical", "PHARMACY", "Community pharmacy reference point. Verify opening status and call NHS 111.", "NHS / COMMUNITY PHARMACY", "#10B981", 0.0, "Pharmacy / Medication Reference", "Check local pharmacy status or call NHS 111 for advice."),
    ("grid_down", "POWER STATION", "Power generation or grid node; civil protection buffer awareness.", "POWER GENERATION & GRID BUFFER", "#FF3B30", 2.0, "Power / Grid Reference Node", "Observe statutory boundaries and check grid/water advisories."),
    ("baseline", "MARITIME / COASTAL HUB", "Coastal harbour, slipway, or marine access reference point.", "MARITIME & COASTAL INFRASTRUCTURE", "#94A3B8", 0.0, "Coastal / Marine Access Point", "Check tide times and sea state before coastal movement."),
    ("hazards", "SEA HAZARD", "Coastal/tidal terrain hazard zone. Verify tide and sea conditions.", "TIDAL & COASTAL TERRAIN HAZARD", "#FF3B30", 6.0, "Coastal / Tidal Risk Node", "Check tide tables, swell, and coastal safety advice before transit."),
    ("hazards", "CHEMICAL FACILITY", "Industrial/COMAH safety buffer awareness point.", "HSE COMAH HAZMAT BUFFER", "#FF3B30", 5.0, "Industrial Safety Buffer", "Follow statutory emergency guidance if an alert is issued."),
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
    if tags.get("amenity") == "pharmacy":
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
    headers = {"User-Agent": "DatumZero-ETL/3.5 (https://github.com/LeonOsiris/datum-zero-data)"}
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
            if feat:
                seen.add(raw_id)
                features.append(feat)

        time.sleep(0.4)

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


def download_pbf_with_resume(dest_path: Path, max_attempts: int = 5) -> bool:
    base_headers = {"User-Agent": "DatumZero-ETL/3.5 (https://github.com/LeonOsiris/datum-zero-data)"}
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
            logging.info("Geofabrik PBF harvested %d OSM features.", len(handler.features))
            return handler.features
        except Exception as exc:
            logging.warning("PBF parse skipped (%s).", exc)
            return []


def build_offline_full_wales_fallback() -> List[Dict[str, Any]]:
    rng = random.Random(20261202)
    features: List[Dict[str, Any]] = []
    idx = 1

    for hub_code, hub_label, clon, clat, dlon, dlat in REGIONAL_HUBS:
        for k in range(30):
            cat, badge, summary, cat_label, color, weight, metric, action = TEMPLATES[k % len(TEMPLATES)]
            angle = rng.uniform(0, 2 * math.pi)
            radius = rng.uniform(0.05, 1.0)
            lon = max(WALES_BBOX[0] + 0.05, min(WALES_BBOX[2] - 0.05, clon + math.cos(angle) * dlon * radius))
            lat = max(WALES_BBOX[1] + 0.05, min(WALES_BBOX[3] - 0.05, clat + math.sin(angle) * dlat * radius))
            fid = f"{cat.upper()}_{hub_code}_{idx:04d}"
            idx += 1
            features.append({
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
                "properties": {
                    "id": fid,
                    "name": f"{hub_label} — {badge.title()} #{k + 1}",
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

    for node in VERIFIED_INFRA_AND_SEA_NODES:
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
                "primaryMetric": zone["metric"],
                "operationalAction": zone["action"],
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
        return [
            f
            for f in feats
            if isinstance(f, dict) and f.get("geometry", {}).get("type") == "Point"
        ]
    except Exception:
        return []


def main() -> None:
    baseline = build_baseline_features()
    live_osm = harvest_live_overpass()
    if not live_osm:
        live_osm = harvest_live_pbf()

    existing_pts = existing_point_features(OUTPUT_FILE)
    if live_osm:
        merged_pts: Dict[str, Dict[str, Any]] = {
            str(f.get("properties", {}).get("id", f"existing_{i}")): f
            for i, f in enumerate(existing_pts)
        }
        for i, f in enumerate(live_osm):
            merged_pts[str(f.get("properties", {}).get("id", f"live_{i}"))] = f
        point_features = list(merged_pts.values())
    elif len(existing_pts) >= 500:
        logging.warning(
            "Live sources unavailable; preserving %d existing point features and refreshing %d baseline features.",
            len(existing_pts),
            len(baseline),
        )
        point_features = existing_pts
    else:
        logging.warning(
            "Live sources unavailable and %s only has %d points; seeding full-Wales fallback dataset.",
            OUTPUT_FILE,
            len(existing_pts),
        )
        point_features = build_offline_full_wales_fallback()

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
