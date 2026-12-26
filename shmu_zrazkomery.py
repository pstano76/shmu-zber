#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
shmu_zrazkomery.py  -  verzia 1.0.0 (2026-12-26)

Zber automatickych ZRAZKOMERNYCH stanic SHMU (opendata.shmu.sk, precipitation/now/).
Samostatny skript vedla shmu_zber.py: ma vlastny stav a vystupy, takze jeho chyba
neohrozi zber klimatologickych stanic. Pouziva len pomocne funkcie z shmu_zber.py.

Minutove hodnoty (zrazky, teplota) prepocita na hodinove; surove data sa neukladaju.
Cas je v UTC, 'cas_hodina' = zaciatok hodiny.

Oneskorene zaznamy: hodina sa zapise hned, ked ma vsetkych 60 minut, inak 3 h po svojom
zaciatku voci najnovsej minute v datach. Neuplna hodina ostava 7 dni v pamati, a ak zvysne
minuty este pridu, riadok v CSV sa doplni. Riadok sa nikdy neprepise menej uplnym.

Vystupy (v priecinku --vystup, predvolene ./data):
  zrazkomery/RRRR/MM/zra_hodinove_RRRR-MM-DD.csv
  stav/zrazkomery.json.gz    (spracovane subory a minuty neuplnych hodin)
  stav/log_zrazkomery.txt
"""

import argparse
import csv
import datetime as dt
import gzip
import json
import os
import re
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

from shmu_zber import (Log, MIN_MINUT_PRIEMER, MIN_MINUT_SUCET, PARALELNE_STAHOVANIA,
                       cislo, nacitaj_json, stiahni, zaokruhli, zoznam_priecinka)

VERZIA = "1.0.0"
ZAKLAD_URL = "https://opendata.shmu.sk/meteorology/precipitation/now/data/"
ZAPIS_PO_MIN = 180       # neuplna hodina sa zapise tolko minut po svojom zaciatku
MAX_ONESKORENIE_DNI = 365  # starsi zaznam je chybny datum, nie oneskorenie
PAMAT_DNI = 7            # ako dlho sa caka na zvysne minuty neuplnej hodiny
STLPCE = ["ind_zra", "cas_hodina", "pocet_minut", "zra_uhrn", "t_priemer", "t_min", "t_max"]
RE_MINUTA = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}")


def spocitaj(minuty):
    """minuty = {'MM': [zrazky, teplota]} jednej stanice a hodiny -> riadok bez kluca."""
    zra = [z for z, _ in minuty.values() if z is not None]
    t = [x for _, x in minuty.values() if x is not None]
    ma_t = len(t) >= MIN_MINUT_PRIEMER
    return {
        "pocet_minut": len(minuty),
        "zra_uhrn": zaokruhli(sum(zra)) if len(zra) >= MIN_MINUT_SUCET else "",
        "t_priemer": zaokruhli(sum(t) / len(t)) if ma_t else "",
        "t_min": zaokruhli(min(t)) if ma_t else "",
        "t_max": zaokruhli(max(t)) if ma_t else "",
    }


def zapis(vystup, hodiny):
    """hodiny = {'ind|RRRR-MM-DDTHH:00': minuty}. Vrati (nove, doplnene) pocty riadkov."""
    nove = doplnene = 0
    dni = {}
    for kluc, minuty in hodiny.items():
        ind, hodina = kluc.split("|")
        dni.setdefault(hodina[:10], []).append((ind, hodina, minuty))
    for den, polozky in dni.items():
        cesta = os.path.join(vystup, "zrazkomery", den[:4], den[5:7], "zra_hodinove_%s.csv" % den)
        os.makedirs(os.path.dirname(cesta), exist_ok=True)
        riadky = {}
        if os.path.exists(cesta):
            with open(cesta, newline="", encoding="utf-8") as f:
                riadky = {(r["ind_zra"], r["cas_hodina"]): r for r in csv.DictReader(f)}
        zmena = False
        for ind, hodina, minuty in polozky:
            stary = riadky.get((ind, hodina))
            if stary and int(stary["pocet_minut"]) >= len(minuty):
                continue
            riadky[(ind, hodina)] = dict(spocitaj(minuty), ind_zra=ind, cas_hodina=hodina)
            zmena = True
            if stary:
                doplnene += 1
            else:
                nove += 1
        if not zmena:
            continue
        with open(cesta + ".tmp", "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=STLPCE, lineterminator="\n")
            w.writeheader()
            for k in sorted(riadky, key=lambda k: (k[1], int(k[0]) if k[0].isdigit() else 0, k[0])):
                w.writerow(riadky[k])
        os.replace(cesta + ".tmp", cesta)
    return nove, doplnene


def uloz_stav(cesta, stav):
    """gzip bez casu vytvorenia, aby sa bez novych dat subor v gite nemenil."""
    os.makedirs(os.path.dirname(cesta), exist_ok=True)
    text = json.dumps(stav, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    with open(cesta + ".tmp", "wb") as f:
        f.write(gzip.compress(text.encode("utf-8"), mtime=0))
    os.replace(cesta + ".tmp", cesta)


def pridaj(rozpr, obsah, priecinok):
    """Prida minutove zaznamy jedneho suboru z priecinka RRRRMMDD. Vrati (pocet, najnovsia minuta).
    Vynecha zaznamy s nezmyselnym datumom (testovacie, chybne hodiny stanice) a zaporne zrazky."""
    den = dt.datetime.strptime(priecinok, "%Y%m%d")
    od = (den - dt.timedelta(days=MAX_ONESKORENIE_DNI)).strftime("%Y-%m-%dT%H:%M")
    do = (den + dt.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M")
    pocet, najnovsia = 0, ""
    for z in obsah.get("data", []):
        minuta = str(z.get("minuta") or "")[:16]
        if z.get("ind_zra") is None or not RE_MINUTA.fullmatch(minuta) or not od <= minuta <= do:
            continue
        zrazky = cislo(z.get("zra_uhrn"))
        if zrazky is not None and zrazky < 0:
            zrazky = None
        kluc = "%s|%s:00" % (z["ind_zra"], minuta[:13])
        rozpr.setdefault(kluc, {})[minuta[14:16]] = [zrazky, cislo(z.get("t"))]
        najnovsia = max(najnovsia, minuta)
        pocet += 1
    return pocet, najnovsia


def spracuj(zaklad, vystup, log, max_suborov=None, max_minut=None):
    start = time.monotonic()
    cesta_stavu = os.path.join(vystup, "stav", "zrazkomery.json.gz")
    stav = nacitaj_json(cesta_stavu, {})
    hotove = stav.setdefault("hotove", {})            # priecinok -> [subory]
    rozpr = stav.setdefault("rozpracovane", {})       # 'ind|hodina' -> {'MM': [zrazky, teplota]}
    priecinky = sorted(n.rstrip("/") for n, _ in zoznam_priecinka(zaklad) if re.fullmatch(r"\d{8}/", n))
    if not priecinky:
        raise RuntimeError("na serveri nie su ziadne denne priecinky")
    log("Na serveri %d dennych priecinkov (%s az %s)" % (len(priecinky), priecinky[0], priecinky[-1]))
    if hotove and max(hotove) < priecinky[0]:
        log("POZOR: medzera v datach! Posledny spracovany priecinok je %s." % max(hotove))
    for p in [p for p in hotove if p not in priecinky]:
        del hotove[p]

    stiahnute = zaznamy = nove_h = doplnene_h = 0
    dokoncene = True
    for priecinok in priecinky:
        if ((max_suborov is not None and stiahnute >= max_suborov)
                or (max_minut is not None and time.monotonic() - start > max_minut * 60)):
            dokoncene = False
            break
        url_p = zaklad + priecinok + "/"
        uz = set(hotove.get(priecinok, []))
        nove = sorted(n for n, _ in zoznam_priecinka(url_p) if n.endswith(".json") and n not in uz)
        if max_suborov is not None:
            nove = nove[:max_suborov - stiahnute]
        if not nove:
            continue

        def ziskaj(nazov):
            surove = stiahni(url_p + urllib.parse.quote(nazov))
            try:
                return json.loads(surove)
            except ValueError:
                return None                # poskodeny subor sa skusi znova pri dalsom behu

        with ThreadPoolExecutor(PARALELNE_STAHOVANIA) as ex:
            obsahy = dict(zip(nove, ex.map(ziskaj, nove)))
        chybne = [n for n in nove if obsahy[n] is None]
        if chybne:
            log("POZOR: %s - necitatelnych suborov %d, napr. %s" % (priecinok, len(chybne), chybne[0]))
            nove = [n for n in nove if obsahy[n] is not None]
        for obsah in (obsahy[n] for n in nove):
            pocet, najnovsia = pridaj(rozpr, obsah, priecinok)
            zaznamy += pocet
            stav["najnovsia_minuta"] = max(stav.get("najnovsia_minuta", ""), najnovsia)
        hotove[priecinok] = sorted(uz | set(nove))
        stiahnute += len(nove)

        if stav.get("najnovsia_minuta"):
            teraz = dt.datetime.fromisoformat(stav["najnovsia_minuta"])
            hranica = (teraz - dt.timedelta(minutes=ZAPIS_PO_MIN)).strftime("%Y-%m-%dT%H:%M")
            n, d = zapis(vystup, {k: m for k, m in rozpr.items()
                                  if len(m) == 60 or k.split("|")[1] <= hranica})
            nove_h += n
            doplnene_h += d
            zabudni = (teraz - dt.timedelta(days=PAMAT_DNI)).strftime("%Y-%m-%dT%H:%M")
            for k in [k for k, m in rozpr.items() if len(m) == 60 or k.split("|")[1] < zabudni]:
                del rozpr[k]
        uloz_stav(cesta_stavu, stav)       # az po CSV: prerusenie nic nestrati
    log("Stiahnutych %d suborov, %d zaznamov; novych stanica-hodin %d, doplnenych %d, "
        "neuplnych v pamati %d, najnovsia minuta %s UTC" % (
            stiahnute, zaznamy, nove_h, doplnene_h, len(rozpr), stav.get("najnovsia_minuta", "-")))
    if not dokoncene:
        log("Dosiahnuty limit behu, zvysok sa stiahne pri dalsom spusteni.")


def main():
    ap = argparse.ArgumentParser(description="Zber zrazkomernych stanic SHMU (verzia %s)" % VERZIA)
    ap.add_argument("--vystup", default="data", help="cielovy priecinok (predvolene ./data)")
    ap.add_argument("--zaklad", default=ZAKLAD_URL, help="adresa dennych priecinkov (na testovanie)")
    ap.add_argument("--max-suborov", type=int, help="limit novych suborov (test)")
    ap.add_argument("--max-minut", type=float, help="po tomto case uz nezacne dalsi den")
    a = ap.parse_args()
    log = Log(os.path.join(a.vystup, "stav", "log_zrazkomery.txt"))
    log("=== shmu_zrazkomery %s start ===" % VERZIA)
    try:
        spracuj(a.zaklad.rstrip("/") + "/", a.vystup, log, a.max_suborov, a.max_minut)
    except Exception as e:  # noqa: BLE001
        log("CHYBA: %s" % e)
        sys.exit(1)
    log("=== koniec ===")


if __name__ == "__main__":
    main()
