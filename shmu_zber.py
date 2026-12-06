#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
shmu_zber.py  -  verzia 1.0.1 (2026-12-06)

Pravidelny zber otvorenych klimatickych dat SHMU (opendata.shmu.sk).

Co robi pri kazdom spusteni:
  1) MINUTOVE data automatickych stanic (priecinok now/, posuvne okno ~32 dni):
     stiahne iba subory, ktore este nespracoval, a prepocita ich na HODINOVE
     hodnoty pre kazdu stanicu. Surove minutove data sa neukladaju.
  2) DENNE data klimatologickych stanic (priecinok recent/data/daily/):
     stiahne nove alebo zmenene mesacne subory a ulozi ich ako CSV.

Vystupy (v priecinku --vystup, predvolene ./data):
  hodinove/RRRR/MM/aws_hodinove_RRRR-MM-DD.csv
  denne/kli_inter_RRRR-MM.csv
  stav/stav.json            (co uz bolo spracovane)
  stav/rozpracovane.json.gz (minutove zaznamy z este neukoncenych hodin)
  stav/log.txt

Iba standardna kniznica Pythonu 3.9+ (ziadne instalacie).
"""

import argparse
import csv
import datetime as dt
import gzip
import json
import math
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

VERZIA = "1.0.1"

ZAKLAD_URL = "https://opendata.shmu.sk/meteorology/climate/"
URL_MINUTOVE = "now/data/"
URL_DENNE = "recent/data/daily/"

# Hodina sa uzavrie, ked uz mame zaznamy aspon o tolko minut za jej koncom.
REZERVA_UZAVRETIA_MIN = 120
# Kolko hodin dozadu si pamatame, ktore minuty uzavretych hodin uz boli zapocitane
# (na rozlisenie opakovanych a skutocne novych neskorych zaznamov).
PAMAT_MINUT_HODIN = 48
# Minimalny pocet platnych minut v hodine:
MIN_MINUT_PRIEMER = 30   # pre priemery, minima, maxima, smer vetra
MIN_MINUT_SUCET = 54     # pre sucty (zrazky, svit) - 90 % hodiny
PARALELNE_STAHOVANIA = 4
POKUSY = 3
USER_AGENT = "shmu-zber/%s (osobny zber klimatickych dat)" % VERZIA

# ---------------------------------------------------------------------------
# Pravidla prepoctu minutovych hodnot na hodinove
# (nazvy stlpcov podla aws1min_metadata.json SHMU; jednotky podla metadat)
# ---------------------------------------------------------------------------
# (vystupny_stlpec, vstupny_kluc, sposob)
PRAVIDLA = [
    ("t_priemer", "t", "priemer"),          # teplota vzduchu 2 m [°C]
    ("t_min", "t", "min"),
    ("t_max", "t", "max"),
    ("tprz_priemer", "tprz", "priemer"),    # teplota pri zemi 5 cm [°C]
    ("tprz_min", "tprz", "min"),
    ("t_pod5", "t_pod5", "priemer"),        # teplota pody [°C]
    ("t_pod10", "t_pod10", "priemer"),
    ("t_pod20", "t_pod20", "priemer"),
    ("t_pod50", "t_pod50", "priemer"),
    ("t_pod100", "t_pod100", "priemer"),
    ("tlak", "tlak", "priemer"),            # tlak vzduchu [hPa]
    ("vlh_rel", "vlh_rel", "priemer"),      # relativna vlhkost [%]
    ("vlh_pod10", "vlh_pod10", "priemer"),  # objemova vlhkost pody [%]
    ("vlh_pod20", "vlh_pod20", "priemer"),
    ("vlh_pod50", "vlh_pod50", "priemer"),
    ("el_vod_pod10", "el_vod_pod10", "priemer"),  # vodivost pody [dS/m]
    ("el_vod_pod20", "el_vod_pod20", "priemer"),
    ("el_vod_pod50", "el_vod_pod50", "priemer"),
    ("vie_rych_priemer", "vie_pr_rych", "priemer"),  # vietor [m/s]
    ("vie_rych_max", "vie_max_rych", "max"),         # najsilnejsi naraz
    ("vie_smer_priemer", "vie_pr_smer", "smer"),     # [°], vazeny rychlostou
    ("zra_uhrn", "zra_uhrn", "sucet"),      # zrazky [mm]
    ("zra_trv_s", "zra_trv", "sucet"),      # trvanie zrazok [s]
    ("sln_trv_s", "sln_trv", "sucet"),      # slnecny svit [s]
    ("zglo_priemer", "zglo", "priemer"),    # globalne ziarenie [W/m2]
    ("zgama_priemer", "zgama", "priemer"),  # gama ziarenie [nSv/h]
    ("dohl_min", "dohl", "min"),            # dohladnost [m]
    ("sneh_pokr", "sneh_pokr", "posledna"), # snehova pokryvka [cm]
]
STLPCE_HODINOVE = ["ind_kli", "cas_hodina", "pocet_minut"] + [p[0] for p in PRAVIDLA]


# ---------------------------------------------------------------------------
# Pomocne funkcie
# ---------------------------------------------------------------------------
class Log:
    def __init__(self, cesta):
        self.cesta = cesta
        os.makedirs(os.path.dirname(cesta), exist_ok=True)

    def __call__(self, sprava):
        riadok = "%s  %s" % (dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"), sprava)
        print(riadok, flush=True)
        with open(self.cesta, "a", encoding="utf-8") as f:
            f.write(riadok + "\n")


def stiahni(url, timeout=60):
    posledna_chyba = None
    for pokus in range(1, POKUSY + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            posledna_chyba = e
            time.sleep(2 * pokus)
    raise RuntimeError("Stiahnutie zlyhalo: %s (%s)" % (url, posledna_chyba))


RE_ODKAZ = re.compile(r'href="([^"?/][^"]*)"')
RE_DATUM = re.compile(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2})")


def zoznam_priecinka(url):
    """Vrati [(nazov, cas_upravy_alebo_None)] z indexu adresara (Apache)."""
    html = stiahni(url).decode("utf-8", errors="replace")
    vysledok, videne = [], set()
    # spracuj po riadkoch tabulky / riadkoch textu
    for kus in re.split(r"(?i)<tr|\n", html):
        for m in RE_ODKAZ.finditer(kus):
            href = m.group(1)
            if href.startswith(("http:", "https:", "mailto:", "#")):
                continue
            nazov = urllib.parse.unquote(href)
            if nazov in videne:
                continue
            videne.add(nazov)
            d = RE_DATUM.search(kus[m.end():])
            vysledok.append((nazov, d.group(1) if d else None))
    return vysledok


def cislo(h):
    if h is None or isinstance(h, bool):
        return None
    if isinstance(h, (int, float)):
        return float(h) if math.isfinite(h) else None
    try:
        return float(str(h).replace(",", "."))
    except ValueError:
        return None


def zaokruhli(x, miest=2):
    if x is None:
        return ""
    text = "%.*f" % (miest, x)
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("-0", "") else text


def nacitaj_json(cesta, predvolene):
    if not os.path.exists(cesta):
        return predvolene
    otvor = gzip.open if cesta.endswith(".gz") else open
    with otvor(cesta, "rt", encoding="utf-8") as f:
        return json.load(f)


def uloz_json(cesta, data):
    os.makedirs(os.path.dirname(cesta), exist_ok=True)
    docasny = cesta + ".tmp"
    otvor = gzip.open if cesta.endswith(".gz") else open
    with otvor(docasny, "wt", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(docasny, cesta)


# ---------------------------------------------------------------------------
# Prepocet na hodinove
# ---------------------------------------------------------------------------
def spocitaj_hodinu(zaznamy):
    """zaznamy = zoznam minutovych slovnikov jednej stanice v jednej hodine."""
    zaznamy = sorted(zaznamy, key=lambda z: z["minuta"])
    out = {"pocet_minut": len(zaznamy)}
    for stlpec, kluc, sposob in PRAVIDLA:
        if sposob == "smer":
            u = v = 0.0
            n = 0
            for z in zaznamy:
                smer, rych = cislo(z.get(kluc)), cislo(z.get("vie_pr_rych"))
                if smer is None:
                    continue
                w = rych if rych is not None else 1.0
                u += w * math.sin(math.radians(smer))
                v += w * math.cos(math.radians(smer))
                n += 1
            if n >= MIN_MINUT_PRIEMER and (abs(u) > 1e-9 or abs(v) > 1e-9):
                smer = (math.degrees(math.atan2(u, v)) + 360.0) % 360.0
                out[stlpec] = 0.0 if round(smer) >= 360 else smer
            else:
                out[stlpec] = None
            continue
        hodnoty = [cislo(z.get(kluc)) for z in zaznamy]
        hodnoty = [h for h in hodnoty if h is not None]
        if sposob == "posledna":
            out[stlpec] = hodnoty[-1] if hodnoty else None
        elif sposob == "sucet":
            out[stlpec] = sum(hodnoty) if len(hodnoty) >= MIN_MINUT_SUCET else None
        elif len(hodnoty) < MIN_MINUT_PRIEMER:
            out[stlpec] = None
        elif sposob == "priemer":
            out[stlpec] = sum(hodnoty) / len(hodnoty)
        elif sposob == "min":
            out[stlpec] = min(hodnoty)
        elif sposob == "max":
            out[stlpec] = max(hodnoty)
    return out


def zapis_hodiny(vystup, hodiny):
    """hodiny = {(ind_kli, 'RRRR-MM-DDTHH:00'): vysledok}. Doplni do dennych CSV."""
    podla_dna = {}
    for (stanica, hodina), vysl in hodiny.items():
        podla_dna.setdefault(hodina[:10], []).append((stanica, hodina, vysl))
    for den, riadky in sorted(podla_dna.items()):
        cesta = os.path.join(vystup, "hodinove", den[:4], den[5:7], "aws_hodinove_%s.csv" % den)
        os.makedirs(os.path.dirname(cesta), exist_ok=True)
        existujuce = {}
        if os.path.exists(cesta):
            with open(cesta, newline="", encoding="utf-8") as f:
                for r in csv.DictReader(f):
                    existujuce[(r["ind_kli"], r["cas_hodina"])] = r
        for stanica, hodina, vysl in riadky:
            r = {"ind_kli": stanica, "cas_hodina": hodina, "pocet_minut": vysl["pocet_minut"]}
            for stlpec, _, sposob in PRAVIDLA:
                r[stlpec] = zaokruhli(vysl[stlpec], 0 if sposob == "smer" else 2)
            existujuce[(stanica, hodina)] = r
        docasny = cesta + ".tmp"
        with open(docasny, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=STLPCE_HODINOVE)
            w.writeheader()
            for k in sorted(existujuce, key=lambda k: (k[1], int(k[0]) if k[0].isdigit() else 0, k[0])):
                w.writerow(existujuce[k])
        os.replace(docasny, cesta)
    return len(podla_dna)


# ---------------------------------------------------------------------------
# 1) Minutove data -> hodinove
# ---------------------------------------------------------------------------
def spracuj_minutove(zaklad, vystup, stav, log, max_suborov=None):
    url_data = urllib.parse.urljoin(zaklad, URL_MINUTOVE)
    hotove = stav.setdefault("minutove_hotove", {})        # priecinok -> [subory]
    uzavrete_do = stav.get("hodiny_uzavrete_do")            # 'RRRR-MM-DDTHH:00'
    cesta_buf = os.path.join(vystup, "stav", "rozpracovane.json.gz")
    buffer = nacitaj_json(cesta_buf, [])                    # minutove zaznamy

    priecinky = sorted(n.rstrip("/") for n, _ in zoznam_priecinka(url_data)
                       if re.fullmatch(r"\d{8}/", n))
    log("Minutove: na serveri %d dennych priecinkov (%s az %s)" % (
        len(priecinky), priecinky[0] if priecinky else "-", priecinky[-1] if priecinky else "-"))
    if priecinky and hotove:
        najstarsi_server = priecinky[0]
        najnovsi_hotovy = max(hotove)
        if najnovsi_hotovy < najstarsi_server:
            log("POZOR: medzera v datach! Posledny spracovany priecinok %s je starsi "
                "ako najstarsi na serveri %s." % (najnovsi_hotovy, najstarsi_server))

    # vycisti stav od priecinkov, ktore uz na serveri nie su
    for p in list(hotove):
        if p not in priecinky:
            del hotove[p]

    masky = stav.setdefault("uzavrete_minuty", {})         # 'ind|hodina' -> bitova maska minut
    neskore_opak = neskore_nove = neskore_stare = 0
    nove_podla_hodiny = {}
    hodiny_v_pamati = {k.split("|")[1] for k in masky}
    stiahnute = 0
    nove_hodiny_spolu = 0
    for priecinok in priecinky:
        url_p = url_data + priecinok + "/"
        subory = sorted(n for n, _ in zoznam_priecinka(url_p) if n.endswith(".json"))
        uz = set(hotove.get(priecinok, []))
        nove = [s for s in subory if s not in uz]
        if max_suborov is not None:
            nove = nove[:max(0, max_suborov - stiahnute)]
        if not nove:
            continue

        def ziskaj(nazov):
            surove = stiahni(url_p + urllib.parse.quote(nazov))
            return nazov, json.loads(surove.decode("utf-8"))

        with ThreadPoolExecutor(PARALELNE_STAHOVANIA) as ex:
            vysledky = list(ex.map(ziskaj, nove))
        for nazov, obsah in vysledky:
            for z in obsah.get("data", []):
                if z.get("ind_kli") is None or not z.get("minuta"):
                    continue
                hodina = str(z["minuta"])[:13] + ":00"
                if uzavrete_do and hodina <= uzavrete_do:
                    kluc_m = "%s|%s" % (z["ind_kli"], hodina)
                    minuta_c = int(str(z["minuta"])[14:16])
                    if kluc_m in masky:
                        if masky[kluc_m] >> minuta_c & 1:
                            neskore_opak += 1
                        else:
                            neskore_nove += 1
                            nove_podla_hodiny[hodina] = nove_podla_hodiny.get(hodina, 0) + 1
                    elif hodina in hodiny_v_pamati:
                        # hodina je v pamati, ale stanica v nej nemala ziadny zaznam
                        neskore_nove += 1
                        nove_podla_hodiny[hodina] = nove_podla_hodiny.get(hodina, 0) + 1
                    else:
                        neskore_stare += 1
                    continue
                buffer.append(z)
            uz.add(nazov)
            stiahnute += 1
        hotove[priecinok] = sorted(uz)

        # uzavri hodiny, ktore su uz kompletne
        if buffer:
            najnovsia = max(str(z["minuta"])[:16] for z in buffer)
            hranica = (dt.datetime.fromisoformat(najnovsia)
                       - dt.timedelta(minutes=60 + REZERVA_UZAVRETIA_MIN))
            hranica_h = hranica.strftime("%Y-%m-%dT%H:00")
            skupiny, zostava = {}, []
            for z in buffer:
                hodina = str(z["minuta"])[:13] + ":00"
                if hodina <= hranica_h:
                    kluc = (str(z["ind_kli"]), hodina)
                    skupiny.setdefault(kluc, {})[str(z["minuta"])] = z  # bez duplicit
                else:
                    zostava.append(z)
            if skupiny:
                for (stanica, hodina), minuty in skupiny.items():
                    maska = 0
                    for m in minuty:
                        maska |= 1 << int(m[14:16])
                    masky["%s|%s" % (stanica, hodina)] = maska
                    hodiny_v_pamati.add(hodina)
                vysl = {k: spocitaj_hodinu(list(v.values())) for k, v in skupiny.items()}
                zapis_hodiny(vystup, vysl)
                nove_hodiny_spolu += len(vysl)
                posledna = max(k[1] for k in skupiny)
                if not uzavrete_do or posledna > uzavrete_do:
                    uzavrete_do = posledna
                    stav["hodiny_uzavrete_do"] = uzavrete_do
            buffer = zostava
        # priebezne ulozenie (ak by beh prerusili)
        uloz_json(cesta_buf, buffer)
        uloz_json(os.path.join(vystup, "stav", "stav.json"), stav)
        if max_suborov is not None and stiahnute >= max_suborov:
            break

    # zabudni masky starsie ako PAMAT_MINUT_HODIN
    if uzavrete_do:
        hranica_pamati = (dt.datetime.fromisoformat(uzavrete_do)
                          - dt.timedelta(hours=PAMAT_MINUT_HODIN)).strftime("%Y-%m-%dT%H:00")
        for k in [k for k in masky if k.split("|")[1] < hranica_pamati]:
            del masky[k]
    uloz_json(cesta_buf, buffer)
    log("Minutove: stiahnutych %d novych suborov, zapisanych %d stanica-hodin, "
        "uzavrete do %s, rozpracovanych zaznamov %d"
        % (stiahnute, nove_hodiny_spolu, uzavrete_do, len(buffer)))
    log("Neskore zaznamy (prisli po uzavreti hodiny, nezapocitane): opakovane %d, "
        "NOVE %d, starsie ako pamat %d" % (neskore_opak, neskore_nove, neskore_stare))
    if nove_podla_hodiny:
        top = sorted(nove_podla_hodiny.items(), key=lambda x: -x[1])[:10]
        log("NOVE neskore zaznamy podla hodiny (najviac): " +
            ", ".join("%s: %d" % (h, n) for h, n in top))


# ---------------------------------------------------------------------------
# 2) Denne klimatologicke data
# ---------------------------------------------------------------------------
def spracuj_denne(zaklad, vystup, stav, log):
    url_d = urllib.parse.urljoin(zaklad, URL_DENNE)
    hotove = stav.setdefault("denne_hotove", {})   # 'RRRR-MM' -> cas upravy na serveri
    mesiace = [(n.rstrip("/"), cas) for n, cas in zoznam_priecinka(url_d)
               if re.fullmatch(r"\d{4}-\d{2}/", n)]
    nove = 0
    for mesiac, cas in sorted(mesiace):
        if hotove.get(mesiac) == cas and cas is not None:
            continue
        url_m = url_d + mesiac + "/"
        subory = [n for n, _ in zoznam_priecinka(url_m) if n.endswith(".json")]
        if not subory:
            continue
        obsah = json.loads(stiahni(url_m + urllib.parse.quote(subory[0]), timeout=180).decode("utf-8"))
        data = obsah.get("data", [])
        stlpce = []
        for z in data:
            for k in z:
                if k not in stlpce:
                    stlpce.append(k)
        cesta = os.path.join(vystup, "denne", "kli_inter_%s.csv" % mesiac)
        os.makedirs(os.path.dirname(cesta), exist_ok=True)
        with open(cesta + ".tmp", "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=stlpce)
            w.writeheader()
            for z in data:
                w.writerow({k: ("" if z.get(k) is None else z.get(k)) for k in stlpce})
        os.replace(cesta + ".tmp", cesta)
        zmena = "aktualizovany" if mesiac in hotove else "novy"
        hotove[mesiac] = cas
        nove += 1
        log("Denne: %s %s, %d zaznamov, %d stanic" % (
            mesiac, zmena, len(data), len({z.get("ind_kli") for z in data})))
    log("Denne: na serveri %d mesiacov, stiahnutych/aktualizovanych %d" % (len(mesiace), nove))


# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="Zber klimatickych dat SHMU (verzia %s)" % VERZIA)
    ap.add_argument("--vystup", default="data", help="cielovy priecinok (predvolene ./data)")
    ap.add_argument("--zaklad", default=ZAKLAD_URL, help="zakladna adresa (na testovanie)")
    ap.add_argument("--len", choices=["minutove", "denne"], help="spracuj iba jednu cast")
    ap.add_argument("--max-suborov", type=int, help="limit novych minutovych suborov (test)")
    a = ap.parse_args()
    if not a.zaklad.endswith("/"):
        a.zaklad += "/"

    log = Log(os.path.join(a.vystup, "stav", "log.txt"))
    cesta_stavu = os.path.join(a.vystup, "stav", "stav.json")
    stav = nacitaj_json(cesta_stavu, {})
    log("=== shmu_zber %s start ===" % VERZIA)
    chyby = 0
    for cast, funkcia in (("minutove", lambda: spracuj_minutove(a.zaklad, a.vystup, stav, log, a.max_suborov)),
                          ("denne", lambda: spracuj_denne(a.zaklad, a.vystup, stav, log))):
        if a.len and a.len != cast:
            continue
        try:
            funkcia()
        except Exception as e:  # noqa: BLE001
            chyby += 1
            log("CHYBA v casti %s: %s" % (cast, e))
        uloz_json(cesta_stavu, stav)
    stav["posledny_beh"] = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stav["verzia"] = VERZIA
    uloz_json(cesta_stavu, stav)
    log("=== koniec, chyb: %d ===" % chyby)
    sys.exit(1 if chyby else 0)


if __name__ == "__main__":
    main()
