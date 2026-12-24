"""Modèle de simulation déterministe d'une flotte de bus (sans dépendance externe).

Chaque bus suit un calendrier de pannes du circuit d'air comprimé. Avant la plupart
des pannes, les signaux se dégradent progressivement (48 à 96 h). Les noms des signaux
reprennent ceux de MetroPT-3 (TP2, TP3, réservoirs, courant moteur, température d'huile).
"""
import hashlib
import hmac
import math
import random
from datetime import datetime, timedelta, timezone
from functools import lru_cache

ANCHOR = datetime(2026, 1, 1, tzinfo=timezone.utc)
SEED = 42
MEAN_DAYS_BETWEEN_FAILURES = 25
REPAIR_HOURS = 6
SUDDEN_FAILURE_RATE = 0.15  # pannes sans signe avant-coureur
MODELS = ["Scania Irizar 12m", "Mercedes Conecto 12m", "Mercedes Conecto 18m"]


def bus_id(i):
    return f"BUS-{i:04d}"


def model_of(i):
    return MODELS[i % len(MODELS)]


def pseudonym(driver_id, salt):
    """Pseudonymisation à la source : HMAC-SHA256 tronqué (non réversible sans le sel)."""
    return hmac.new(salt.encode(), driver_id.encode(), hashlib.sha256).hexdigest()[:16]


@lru_cache(maxsize=None)
def failures(i, horizon_days=730):
    """Liste (début_panne, durée_dégradation_h) du bus i depuis ANCHOR."""
    rng = random.Random(f"{SEED}-fail-{i}")
    out, t = [], ANCHOR
    end = ANCHOR + timedelta(days=horizon_days)
    while True:
        t += timedelta(days=max(6.0, rng.expovariate(1 / MEAN_DAYS_BETWEEN_FAILURES)))
        if t >= end:
            return tuple(out)
        degradation = 0 if rng.random() < SUDDEN_FAILURE_RATE else rng.uniform(48, 96)
        out.append((t.replace(minute=0, second=0, microsecond=0), degradation))


def state(i, ts):
    """Retourne (sévérité 0..1, en_réparation)."""
    for start, degradation in failures(i):
        if start <= ts < start + timedelta(hours=REPAIR_HOURS):
            return 1.0, True
        remaining = (start - ts).total_seconds() / 3600
        if 0 < remaining <= degradation:
            return 1 - remaining / degradation, False
    return 0.0, False


def reading(i, ts, salt):
    """Un message de télémétrie, ou None si le bus est à l'atelier / hors service."""
    if not 5 <= ts.hour < 23:
        return None
    severity, repairing = state(i, ts)
    if repairing:
        return None
    rng = random.Random(f"{SEED}-{i}-{int(ts.timestamp())}")
    profile = random.Random(f"{SEED}-bus-{i}")
    p_offset, t_offset = profile.gauss(0, 0.15), profile.gauss(0, 2.0)
    # épisodes parasites (forte sollicitation) : ressemblent à un début de panne
    day_rng = random.Random(f"{SEED}-noise-{i}-{ts.date()}")
    stress = 0.35 if day_rng.random() < 0.05 else 0.0
    s = max(severity, stress)
    loaded = rng.random() < 0.30 + 0.40 * s
    tp3 = 8.9 + p_offset - 1.0 * s + rng.gauss(0, 0.35)
    heat = 4 * math.sin((ts.hour - 8) / 24 * 2 * math.pi)
    driver = f"DRV-{(i * 3 + ts.hour // 8 + ts.toordinal()) % 2000:05d}"
    return {
        "msg_id": f"{bus_id(i)}-{int(ts.timestamp())}",
        "bus_id": bus_id(i),
        "ts": ts.isoformat(),
        "driver_pseudo": pseudonym(driver, salt),
        "lat": round(33.5731 + rng.uniform(-0.06, 0.06), 5),
        "lon": round(-7.5898 + rng.uniform(-0.09, 0.09), 5),
        "tp2": round(max(0.0, 8.6 - 0.8 * s + rng.gauss(0, 0.3)) if loaded else 0.0, 3),
        "tp3": round(tp3, 3),
        "reservoirs": round(tp3 + rng.gauss(0, 0.03), 3),
        "oil_temp": round(62 + t_offset + heat + 9 * s + rng.gauss(0, 2.5), 2),
        "motor_current": round((7.0 if loaded else 4.0) + rng.gauss(0, 0.4), 3),
    }


def corrupt(msg, rng):
    """Anomalies de qualité volontaires : valeur hors plage ou identifiant manquant."""
    bad = dict(msg)
    if rng.random() < 0.5:
        bad["tp3"] = -999.0
    else:
        bad["bus_id"] = None
    bad["msg_id"] = msg["msg_id"] + "-bad"
    return bad


def failure_records(i, start, end):
    """Lignes « panne » et « ordre de travail » pour la base de maintenance."""
    out = []
    for when, degradation in failures(i):
        if start <= when <= end:
            key = f"{bus_id(i)}-{when:%Y%m%d%H}"
            rng = random.Random(key)
            out.append({
                "panne_id": key,
                "bus_id": bus_id(i),
                "debut": when,
                "composant": "circuit air comprimé",
                "gravite": "élevée" if degradation == 0 else rng.choice(["moyenne", "élevée"]),
                "cloture": when + timedelta(hours=REPAIR_HOURS),
                "cout": round(rng.uniform(4000, 12000), 2),
                "technicien": f"Technicien {rng.randint(1, 30)}",
            })
    return out
