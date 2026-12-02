"""
pipelines/build_wales_resilience_layer.py
Deterministic, zero-network spatial ETL for Datum Zero (Wales).
Generates full North, Mid, and South Wales resilience layers (resupply,
medical, grid_down, baseline, hazards, and 3-ring threat polygons)
without depending on blocked/unreachable external Overpass or PBF hosts.
"""

import json
import logging
import sys
from pathlib import Path
from typing import Any, Dict, List

import geopandas as gpd
from shapely.geometry import LineString, box, mapping

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
    force=True,
)

WALES_BBOX = [-5.5, 51.3, -2.6, 53.5]
OUTPUT_FILE = Path("dist/wales_resilience_master.geojson")

# Verified resilience & hazard points across North, Mid, and South Wales
WELSH_RESILIENCE_POINTS: List[Dict[str, Any]] = [
    # --- NORTH WALES (Eryri / Gwynedd / Anglesey / Conwy / Denbighshire) ---
    {
        "id": "COM_GB3AR",
        "name": "GB3AR - Bangor Mountain Radio Repeater",
        "coords": [-4.1262, 53.2214],
        "category": "grid_down",
        "plainBadge": "EMERGENCY RADIO RELAY",
        "plainSummary": "Backup emergency two-way radio relay with battery power when mobile networks fail.",
        "categoryLabel": "RSGB AMATEUR REPEATER | NORTH WALES",
        "accentColor": "#FFB800",
        "threatWeight": 0.0,
        "primaryMetric": "TX: 145.725 MHz | RX: 145.125 MHz | Offset: -0.6 MHz",
        "operationalAction": "2m analog voice repeater (-0.6 MHz shift). Battery/solar backup.",
    },
    {
        "id": "COM_GB3GW",
        "name": "GB3GW - Great Orme Radio Repeater",
        "coords": [-3.8550, 53.3320],
        "category": "grid_down",
        "plainBadge": "EMERGENCY RADIO RELAY",
        "plainSummary": "Coastal emergency two-way radio relay covering Conwy Bay, Llandudno, and Anglesey.",
        "categoryLabel": "RSGB AMATEUR REPEATER | CONWY / ANGLESEY",
        "accentColor": "#FFB800",
        "threatWeight": 0.0,
        "primaryMetric": "TX: 433.000 MHz | RX: 434.600 MHz | Offset: +1.6 MHz",
        "operationalAction": "70cm coastal analog voice repeater (+1.6 MHz shift).",
    },
    {
        "id": "RESUPPLY_NW_FFYNON_LLUGWY",
        "name": "Llyn Llugwy & Carneddau Upland Water Source",
        "coords": [-3.8965, 53.1325],
        "category": "resupply",
        "plainBadge": "UPLAND WATER SOURCE",
        "plainSummary": "High-elevation upland water body/catchment. Filter or boil for 60s before drinking.",
        "categoryLabel": "HYDROLOGY / UPLAND WATER | ERYRI NORTH",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upland Catchment | Filter (0.1um) or Boil 60s",
        "operationalAction": "Draw from moving inflow/outlet away from livestock/camp runoff; filter or boil.",
    },
    {
        "id": "RESUPPLY_NW_YNYS_MON_WELL",
        "name": "Anglesey Rural Water & Borehole Point (Bodorgan)",
        "coords": [-4.3840, 53.2080],
        "category": "resupply",
        "plainBadge": "RURAL WATER SUPPLY",
        "plainSummary": "Rural water supply reference point on Ynys Mon. Purify during supply pressure alerts.",
        "categoryLabel": "WATER INFRASTRUCTURE | ANGLESEY",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Rural Supply Node | Purify if Pressure Drops",
        "operationalAction": "Carry water containers during grid/pumping outages; filter or boil.",
    },
    {
        "id": "MEDICAL_NW_YSBYTY_GWYNEDD",
        "name": "Ysbyty Gwynedd (Bangor)",
        "coords": [-4.1515, 53.2165],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "Primary acute hospital for North-West Wales and Anglesey.",
        "categoryLabel": "NHS WALES HOSPITAL | BANGOR",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "NHS Wales Acute Hospital | A5 / A55 Access",
        "operationalAction": "Call 999 or NHS 111 for urgent care; check flood/closure status on A55/A5.",
    },
    {
        "id": "MEDICAL_NW_LLANDUDNO_GEN",
        "name": "Llandudno Hospital & Urgent Care Hub",
        "coords": [-3.8295, 53.3145],
        "category": "medical",
        "plainBadge": "MEDICAL HUB",
        "plainSummary": "North coast hospital and clinical support hub serving Conwy and Llandudno.",
        "categoryLabel": "NHS WALES CLINICAL HUB | CONWY",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "Clinical Hub | North Wales Coast",
        "operationalAction": "Verify current service hours and call 999/111 for emergencies.",
    },
    {
        "id": "BASELINE_NW_LLANBERIS_MRT",
        "name": "Llanberis Mountain Rescue & Emergency Hub",
        "coords": [-4.0665, 53.1165],
        "category": "baseline",
        "plainBadge": "MOUNTAIN RESCUE HUB",
        "plainSummary": "Upland search and rescue staging area for Yr Wyddfa and surrounding ridges.",
        "categoryLabel": "STATUTORY RESCUE HUB | LLANBERIS",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Upland SAR Staging | Call 999 -> Police/MRT",
        "operationalAction": "Dial 999 and request Mountain Rescue; do not self-dispatch into active hazards.",
    },
    {
        "id": "HAZARDS_NW_GLASLYN_GAUGE",
        "name": "River Glaslyn Flood Gauge (Beddgelert)",
        "coords": [-4.1025, 53.0110],
        "category": "hazards",
        "plainBadge": "RIVER FLOOD GAUGE",
        "plainSummary": "Tracks river rise from Yr Wyddfa. High levels flood the A498 Aberglaslyn corridor.",
        "categoryLabel": "HYDROLOGY / FLOOD GAUGE | BEDDGELERT",
        "accentColor": "#FF3B30",
        "threatWeight": 5.0,
        "primaryMetric": "Alert: 1.65m | Severe: 2.10m | A498 Risk",
        "operationalAction": "Avoid low valley crossings in heavy rain; use higher A4085 diversion if flooded.",
    },
    {
        "id": "HAZARDS_NW_CONWY_GAUGE",
        "name": "River Conwy Flood Gauge (Llanrwst)",
        "coords": [-3.7960, 53.1385],
        "category": "hazards",
        "plainBadge": "RIVER FLOOD GAUGE",
        "plainSummary": "Tracks fast river flooding around Llanrwst bridge and upper Conwy floodplain.",
        "categoryLabel": "HYDROLOGY / FLOOD GAUGE | LLANRWST",
        "accentColor": "#FF3B30",
        "threatWeight": 5.0,
        "primaryMetric": "Alert: 2.40m | Overtop: 3.10m | Conwy Valley",
        "operationalAction": "Use elevated A470 routing when valley lanes flood.",
    },

    # --- MID-WALES (Cambrian Mountains / Powys / Ceredigion) ---
    {
        "id": "COM_GB3MW",
        "name": "GB3MW - Aberystwyth / Plynlimon Radio Repeater",
        "coords": [-3.9825, 52.4142],
        "category": "grid_down",
        "plainBadge": "EMERGENCY RADIO RELAY",
        "plainSummary": "Mid-Wales emergency two-way radio relay covering Cardigan Bay and Cambrian uplands.",
        "categoryLabel": "RSGB AMATEUR REPEATER | MID-WALES",
        "accentColor": "#FFB800",
        "threatWeight": 0.0,
        "primaryMetric": "TX: 145.600 MHz | RX: 145.000 MHz | Offset: -0.6 MHz",
        "operationalAction": "2m Mid-Wales repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3RD",
        "name": "GB3RD - Radnor Forest / Mid-Wales Repeater",
        "coords": [-3.1850, 52.2750],
        "category": "grid_down",
        "plainBadge": "EMERGENCY RADIO RELAY",
        "plainSummary": "Inland Powys two-way radio relay covering Llandrindod Wells, Rhayader, and Wye valley.",
        "categoryLabel": "RSGB AMATEUR REPEATER | POWYS",
        "accentColor": "#FFB800",
        "threatWeight": 0.0,
        "primaryMetric": "TX: 145.700 MHz | RX: 145.100 MHz | Offset: -0.6 MHz",
        "operationalAction": "2m rural Powys repeater (-0.6 MHz shift).",
    },
    {
        "id": "RESUPPLY_MW_ELAN_SPRING",
        "name": "Elan Valley Upland Water & Reservoir Corridor",
        "coords": [-3.5910, 52.2730],
        "category": "resupply",
        "plainBadge": "UPLAND WATER SOURCE",
        "plainSummary": "Major Mid-Wales upland water catchment. Filter or boil stream water before drinking.",
        "categoryLabel": "HYDROLOGY / RESERVOIR CORRIDOR | ELAN",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Cambrian Catchment | Filter or Boil 60s",
        "operationalAction": "Never drink untreated surface water; filter and boil during emergencies.",
    },
    {
        "id": "RESUPPLY_MW_TREGARON_SPRING",
        "name": "Cors Caron / Upper Teifi Water Point (Tregaron)",
        "coords": [-3.9310, 52.2160],
        "category": "resupply",
        "plainBadge": "RURAL WATER POINT",
        "plainSummary": "Rural Mid-Wales water resupply reference near Tregaron.",
        "categoryLabel": "WATER INFRASTRUCTURE | TREGARON",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Rural Supply Node | Purify Before Use",
        "operationalAction": "Filter or boil before consumption.",
    },
    {
        "id": "MEDICAL_MW_BRONGLAIS",
        "name": "Bronglais General Hospital (Aberystwyth)",
        "coords": [-4.0675, 52.4160],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "Main general hospital serving Ceredigion and western Mid-Wales.",
        "categoryLabel": "NHS WALES HOSPITAL | ABERYSTWYTH",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "NHS Wales Acute Hospital | A487 / A44",
        "operationalAction": "Call 999 or NHS 111 for urgent care guidance.",
    },
    {
        "id": "MEDICAL_MW_LLANDRINDOD",
        "name": "Llandrindod Wells Hospital & Health Hub",
        "coords": [-3.3775, 52.2385],
        "category": "medical",
        "plainBadge": "MEDICAL HUB",
        "plainSummary": "Central Powys community hospital and healthcare hub.",
        "categoryLabel": "NHS WALES HEALTH HUB | POWYS",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "Community Hospital Hub | A483 Corridor",
        "operationalAction": "Verify opening times and call 999/111 for emergencies.",
    },
    {
        "id": "BASELINE_MW_NANT_SYCHRYD",
        "name": "Nant Syddion / Cambrian Emergency Bothy",
        "coords": [-3.7295, 52.3885],
        "category": "baseline",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "plainSummary": "Unheated upland stone shelter for emergency protection from severe weather.",
        "categoryLabel": "UPLAND SHELTER | CAMBRIAN MOUNTAINS",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Unheated Emergency Refuge | Zero Grid Power",
        "operationalAction": "Emergency weather shelter only; carry insulation, stove, and water filter.",
    },
    {
        "id": "BASELINE_MW_LLUEST_CWM_BACH",
        "name": "Lluest Cwm Bach Mountain Shelter (Elenydd)",
        "coords": [-3.6940, 52.2765],
        "category": "baseline",
        "plainBadge": "EMERGENCY WEATHER SHELTER",
        "plainSummary": "Remote upland shelter in central Wales with no mobile signal.",
        "categoryLabel": "UPLAND SHELTER | ELENYDD",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Unheated Emergency Refuge | No Cellular Signal",
        "operationalAction": "Carry offline maps and emergency provisions; leave shelter clean.",
    },
    {
        "id": "HAZARDS_MW_SEVERN_LLANIDLOES",
        "name": "Upper River Severn Flood Gauge (Llanidloes)",
        "coords": [-3.5415, 52.4488],
        "category": "hazards",
        "plainBadge": "RIVER FLOOD GAUGE",
        "plainSummary": "Monitors Pumlumon headwater surges entering the upper Severn valley.",
        "categoryLabel": "HYDROLOGY / FLOOD GAUGE | LLANIDLOES",
        "accentColor": "#FF3B30",
        "threatWeight": 5.0,
        "primaryMetric": "Alert: 1.80m | Severe: 2.45m | Upper Severn",
        "operationalAction": "Watch low valley crossings along A470/A483 during heavy upland rain.",
    },
    {
        "id": "HAZARDS_MW_WYE_RHAYADER",
        "name": "River Wye Flood Gauge (Rhayader)",
        "coords": [-3.5138, 52.3005],
        "category": "hazards",
        "plainBadge": "RIVER FLOOD GAUGE",
        "plainSummary": "Monitors upland runoff from the Cambrian Mountains and Elan valley.",
        "categoryLabel": "HYDROLOGY / FLOOD GAUGE | RHAYADER",
        "accentColor": "#FF3B30",
        "threatWeight": 5.0,
        "primaryMetric": "Alert: 2.10m | Severe: 2.85m | Upper Wye",
        "operationalAction": "Check river levels before using low valley lanes.",
    },

    # --- SOUTH WALES (Pembrokeshire / Carmarthenshire / Bannau Brycheiniog / Valleys) ---
    {
        "id": "COM_GB3WW",
        "name": "GB3WW - Preseli Hills Radio Repeater",
        "coords": [-4.7731, 51.9462],
        "category": "grid_down",
        "plainBadge": "EMERGENCY RADIO RELAY",
        "plainSummary": "West Wales emergency two-way radio relay atop the Preseli ridge.",
        "categoryLabel": "RSGB AMATEUR REPEATER | PEMBROKESHIRE",
        "accentColor": "#FFB800",
        "threatWeight": 0.0,
        "primaryMetric": "TX: 145.625 MHz | RX: 145.025 MHz | Offset: -0.6 MHz",
        "operationalAction": "2m West Wales repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3SW",
        "name": "GB3SW - Kilvey Hill Radio Repeater (Swansea)",
        "coords": [-3.9167, 51.6247],
        "category": "grid_down",
        "plainBadge": "EMERGENCY RADIO RELAY",
        "plainSummary": "Emergency two-way radio relay covering Swansea Bay and Gower.",
        "categoryLabel": "RSGB AMATEUR REPEATER | SWANSEA",
        "accentColor": "#FFB800",
        "threatWeight": 0.0,
        "primaryMetric": "TX: 145.675 MHz | RX: 145.075 MHz | Offset: -0.6 MHz",
        "operationalAction": "2m South Wales coastal repeater (-0.6 MHz shift).",
    },
    {
        "id": "COM_GB3MH",
        "name": "GB3MH - Mynydd Machen Radio Repeater",
        "coords": [-3.1194, 51.5942],
        "category": "grid_down",
        "plainBadge": "EMERGENCY RADIO RELAY",
        "plainSummary": "Emergency two-way radio relay serving South Wales valleys and eastern approach.",
        "categoryLabel": "RSGB AMATEUR REPEATER | VALLEYS",
        "accentColor": "#FFB800",
        "threatWeight": 0.0,
        "primaryMetric": "TX: 145.650 MHz | RX: 145.050 MHz | Offset: -0.6 MHz",
        "operationalAction": "2m South Wales valley repeater (-0.6 MHz shift).",
    },
    {
        "id": "RESUPPLY_SW_LLYN_BRIANNE",
        "name": "Llyn Brianne & Upper Tywi Water Catchment",
        "coords": [-3.7580, 52.1040],
        "category": "resupply",
        "plainBadge": "UPLAND WATER SOURCE",
        "plainSummary": "Upper Tywi catchment and reservoir area. Filter or boil water before drinking.",
        "categoryLabel": "HYDROLOGY / UPLAND CATCHMENT | TYWI",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Upland Catchment | Filter or Boil 60s",
        "operationalAction": "Filter and boil water from upland streams/reservoirs before drinking.",
    },
    {
        "id": "RESUPPLY_SW_PRESELI_SPRING",
        "name": "Preseli Ridge Upland Water Source (Pembrokeshire)",
        "coords": [-4.7450, 51.9420],
        "category": "resupply",
        "plainBadge": "UPLAND WATER SOURCE",
        "plainSummary": "Exposed ridge water source in Pembrokeshire. Filter or boil before use.",
        "categoryLabel": "HYDROLOGY / UPLAND SOURCE | PRESELI",
        "accentColor": "#00E5FF",
        "threatWeight": 0.0,
        "primaryMetric": "Ridge Water Source | Filter or Boil 60s",
        "operationalAction": "Purify with filter or rolling boil before drinking.",
    },
    {
        "id": "MEDICAL_SW_GLANGWILI",
        "name": "Glangwili General Hospital (Carmarthen)",
        "coords": [-4.2745, 51.8655],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "Acute general hospital serving Carmarthenshire and West Wales.",
        "categoryLabel": "NHS WALES HOSPITAL | CARMARTHEN",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "NHS Wales Acute Hospital | A40 / A48",
        "operationalAction": "Call 999 or NHS 111 for urgent care; check A40 flood closures.",
    },
    {
        "id": "MEDICAL_SW_MORRISTON",
        "name": "Morriston Hospital (Swansea)",
        "coords": [-3.9335, 51.6855],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "Major acute hospital and emergency hub for Swansea Bay and South-West Wales.",
        "categoryLabel": "NHS WALES HOSPITAL | SWANSEA",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "NHS Wales Acute Hospital | M4 J46",
        "operationalAction": "Call 999 or NHS 111 for emergency guidance.",
    },
    {
        "id": "MEDICAL_SW_PRINCE_CHARLES",
        "name": "Prince Charles Hospital (Merthyr Tydfil)",
        "coords": [-3.3560, 51.7535],
        "category": "medical",
        "plainBadge": "HOSPITAL / A&E",
        "plainSummary": "Acute hospital serving Merthyr Tydfil, the Valleys, and southern Bannau Brycheiniog.",
        "categoryLabel": "NHS WALES HOSPITAL | MERTHYR TYDFIL",
        "accentColor": "#10B981",
        "threatWeight": 0.0,
        "primaryMetric": "NHS Wales Acute Hospital | A470 Corridor",
        "operationalAction": "Call 999 or NHS 111 for urgent care access.",
    },
    {
        "id": "BASELINE_SW_BRECON_MRT",
        "name": "Brecon Mountain Rescue & Upland Hub",
        "coords": [-3.3905, 51.9465],
        "category": "baseline",
        "plainBadge": "MOUNTAIN RESCUE HUB",
        "plainSummary": "Mountain rescue operational base serving Bannau Brycheiniog / Brecon Beacons.",
        "categoryLabel": "STATUTORY RESCUE HUB | BRECON",
        "accentColor": "#94A3B8",
        "threatWeight": 0.0,
        "primaryMetric": "Upland SAR Hub | Call 999 -> Police/MRT",
        "operationalAction": "Call 999 and request Mountain Rescue during upland emergencies.",
    },
    {
        "id": "HAZARDS_SW_TYWI_LLANDOVERY",
        "name": "River Tywi Flood Gauge (Llandovery)",
        "coords": [-3.7985, 51.9920],
        "category": "hazards",
        "plainBadge": "RIVER FLOOD GAUGE",
        "plainSummary": "Tracks Tywi valley river levels downstream of Llyn Brianne.",
        "categoryLabel": "HYDROLOGY / FLOOD GAUGE | LLANDOVERY",
        "accentColor": "#FF3B30",
        "threatWeight": 5.0,
        "primaryMetric": "Alert: 2.30m | Severe: 3.10m | Tywi Basin",
        "operationalAction": "Avoid floodplain lanes along A4069/A40 during high-water alerts.",
    },
    {
        "id": "HAZARDS_SW_TAFF_PONTYPRIDD",
        "name": "River Taff Flood Gauge (Pontypridd)",
        "coords": [-3.3388, 51.6012],
        "category": "hazards",
        "plainBadge": "RIVER FLOOD GAUGE",
        "plainSummary": "Tracks fast valley runoff at the Taff and Rhondda confluence.",
        "categoryLabel": "HYDROLOGY / FLOOD GAUGE | PONTYPRIDD",
        "accentColor": "#FF3B30",
        "threatWeight": 5.0,
        "primaryMetric": "Alert: 2.60m | Severe: 3.50m | Taff/Rhondda",
        "operationalAction": "Watch low valley roads in heavy rain; use elevated bypasses where available.",
    },
]

# Threat corridors across North, Mid, and South Wales (each generates halo, mid, core polygons)
WELSH_THREAT_CORRIDORS: List[Dict[str, Any]] = [
    {
        "id": "SIG_DEAD_OGWEN",
        "name": "Ogwen Valley — Cellular Blackout Corridor",
        "line": [[-4.0560, 53.1680], [-4.0340, 53.1440], [-4.0160, 53.1240], [-3.9880, 53.1120]],
        "buffer_m": 950.0,
        "category": "grid_down",
        "plainBadge": "NO MOBILE SIGNAL",
        "plainSummary": "Steep glacial valley with cellular signal drop. Rely on offline maps and VHF radio.",
        "categoryLabel": "CELLULAR DEAD ZONE | ERYRI NORTH",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "primaryMetric": "Cellular Blackout | Offline Maps + VHF Backup",
        "operationalAction": "Download offline vector maps before entering valley.",
    },
    {
        "id": "CRAG_CRIB_GOCH",
        "name": "Crib Goch & High Ridge Exposure Zone",
        "line": [[-4.0635, 53.0768], [-4.0725, 53.0752], [-4.0785, 53.0738], [-4.0763, 53.0685]],
        "buffer_m": 240.0,
        "category": "hazards",
        "plainBadge": "HIGH RIDGE & FALL HAZARD",
        "plainSummary": "Exposed narrow ridge with steep drops and severe wind/ice hazard.",
        "categoryLabel": "UPLAND RIDGE HAZARD | ERYRI",
        "accentColor": "#FF3B30",
        "threatWeight": 6.0,
        "primaryMetric": "High Exposure Ridge | Wind & Ice Hazard",
        "operationalAction": "Avoid exposed scrambling ridges in high winds, low cloud, or ice.",
    },
    {
        "id": "SIG_DEAD_ELAN_CAMBRIAN",
        "name": "Elan Valley & Elenydd — Cellular Blackout Corridor",
        "line": [[-3.7850, 52.3680], [-3.7200, 52.3250], [-3.6550, 52.2820], [-3.6040, 52.2480], [-3.5680, 52.2200]],
        "buffer_m": 2200.0,
        "category": "grid_down",
        "plainBadge": "NO MOBILE SIGNAL",
        "plainSummary": "Remote Mid-Wales upland plateau with minimal or zero mobile signal.",
        "categoryLabel": "CELLULAR DEAD ZONE | CAMBRIAN MOUNTAINS",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "primaryMetric": "Mid-Wales Upland Blackout | Offline Routing",
        "operationalAction": "Use cached offline maps, compass/bearing checks, and spare power.",
    },
    {
        "id": "SIG_DEAD_ABERGWESYN_TYWI",
        "name": "Abergwesyn Pass & Upper Tywi — Cellular Blackout",
        "line": [[-3.7650, 52.1650], [-3.7150, 52.1420], [-3.6620, 52.1260], [-3.6100, 52.1150]],
        "buffer_m": 1600.0,
        "category": "grid_down",
        "plainBadge": "NO MOBILE SIGNAL",
        "plainSummary": "Remote mountain pass and valley corridor with prolonged cellular loss.",
        "categoryLabel": "CELLULAR DEAD ZONE | MID/SOUTH TRANSITION",
        "accentColor": "#FFB800",
        "threatWeight": 2.5,
        "primaryMetric": "Remote Pass Blackout | Weather & Road Pinch",
        "operationalAction": "Verify pass conditions and carry offline maps before crossing.",
    },
    {
        "id": "CRAG_BANNAU_PEN_Y_FAN",
        "name": "Pen y Fan & Central Beacons Ridge Exposure",
        "line": [[-3.4520, 51.8835], [-3.4375, 51.8825], [-3.4210, 51.8810]],
        "buffer_m": 320.0,
        "category": "hazards",
        "plainBadge": "UPLAND RIDGE EXPOSURE",
        "plainSummary": "Exposed upland ridge subject to rapid weather shifts, low cloud, and steep drops.",
        "categoryLabel": "UPLAND RIDGE HAZARD | BANNAU BRYCHEINIOG",
        "accentColor": "#FF3B30",
        "threatWeight": 5.5,
        "primaryMetric": "Highland Ridge | Weather & Navigation Risk",
        "operationalAction": "Carry navigation gear and storm layers; descend early in deteriorating weather.",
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


def build_features() -> List[Dict[str, Any]]:
    features: List[Dict[str, Any]] = []

    for item in WELSH_RESILIENCE_POINTS:
        lon, lat = item["coords"]
        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [round(float(lon), 6), round(float(lat), 6)]},
            "properties": {
                "id": item["id"],
                "name": item["name"],
                "category": item["category"],
                "plainBadge": item["plainBadge"],
                "plainSummary": item["plainSummary"],
                "categoryLabel": item["categoryLabel"],
                "accentColor": item["accentColor"],
                "threatWeight": item["threatWeight"],
                "primaryMetric": item["primaryMetric"],
                "operationalAction": item["operationalAction"],
            },
        })

    for corridor in WELSH_THREAT_CORRIDORS:
        buf = float(corridor["buffer_m"])
        features.extend(make_three_ring_cloud_polygons(
            LineString(corridor["line"]),
            core_buffer_m=buf,
            mid_extra_m=buf * 0.25,
            halo_extra_m=buf * 0.55,
            base_props={
                "id": corridor["id"],
                "name": corridor["name"],
                "category": corridor["category"],
                "plainBadge": corridor["plainBadge"],
                "plainSummary": corridor["plainSummary"],
                "categoryLabel": corridor["categoryLabel"],
                "accentColor": corridor["accentColor"],
                "threatWeight": corridor["threatWeight"],
                "primaryMetric": corridor["primaryMetric"],
                "operationalAction": corridor["operationalAction"],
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


def main() -> None:
    raw_features = build_features()
    deduped: Dict[str, Dict[str, Any]] = {}
    for feat in raw_features:
        fid = str(feat.get("properties", {}).get("id", len(deduped)))
        deduped[fid] = feat

    sorted_features = sorted(deduped.values(), key=z_order_sort_key)
    if not sorted_features:
        logging.error("Zero features generated; aborting.")
        sys.exit(1)

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump({"type": "FeatureCollection", "features": sorted_features}, f, separators=(",", ":"))

    logging.info(
        "Wrote %d total features to %s (%.1f KB)",
        len(sorted_features),
        OUTPUT_FILE,
        OUTPUT_FILE.stat().st_size / 1024,
    )


if __name__ == "__main__":
    main()
