# -*- coding: utf-8 -*-
"""Test zberu zrazkomernych stanic na simulovanom serveri: python test/test_zrazkomery.py"""
import csv, datetime as dt, functools, glob, http.server, json, os, sys, tempfile, threading, unittest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import shmu_zrazkomery as zz

D0 = dt.datetime(2026, 1, 9, 23, 0)     # cez polnoc


class Ticho(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a):
        pass


class Test(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        self.srv = os.path.join(self.d.name, "srv")
        os.makedirs(self.srv)
        self.http = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Ticho, directory=self.srv))
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.url = "http://127.0.0.1:%d/" % self.http.server_port

    def tearDown(self):
        self.http.shutdown()
        self.http.server_close()
        self.d.cleanup()

    def subor(self, cas, zaznamy):
        p = os.path.join(self.srv, cas.strftime("%Y%m%d"))
        os.makedirs(p, exist_ok=True)
        with open(os.path.join(p, cas.strftime("aps1min - %Y-%m-%d %H-%M-%S.json")), "w") as f:
            json.dump({"data": [dict(ind_zra=i, minuta=m.strftime("%Y-%m-%dT%H:%M:00"), zra_uhrn=z, t=t)
                                for i, m, z, t in zaznamy]}, f)

    def naplni(self, od=0, po=360, vypadok=()):
        """Stanica 1: 0,1 mm/min, teplota = minuta/10. Stanica 2: 0 mm, bez teploty; vypadok = minuty bez dat."""
        for k in range(od, po, 5):
            z = []
            for j in range(k, k + 5):
                m = D0 + dt.timedelta(minutes=j)
                z.append((1, m, 0.1, m.minute / 10))
                if j not in vypadok:
                    z.append((2, m, 0.0, None))
            self.subor(D0 + dt.timedelta(minutes=k + 5), z)

    def beh(self, meno="v", **kw):
        self.log = []
        v = os.path.join(self.d.name, meno)
        zz.spracuj(self.url, v, self.log.append, **kw)
        r = {}
        for f in sorted(glob.glob(v + "/zrazkomery/*/*/*.csv")):
            with open(f, encoding="utf-8") as h:
                for x in csv.DictReader(h):
                    self.assertIn(x["cas_hodina"][:10], f)
                    self.assertNotIn((x["ind_zra"], x["cas_hodina"]), r)
                    r[(x["ind_zra"], x["cas_hodina"])] = x
        return r

    def odtlacok(self, meno="v"):
        out = {}
        for f in glob.glob(os.path.join(self.d.name, meno, "**", "*"), recursive=True):
            if os.path.isfile(f):
                with open(f, "rb") as h:
                    out[os.path.relpath(f, os.path.join(self.d.name, meno))] = h.read()
        return out

    def test_zname_hodnoty(self):
        self.naplni()
        r = self.beh()
        self.assertEqual(len(r), 12)
        a = r[("1", "2026-01-09T23:00")]
        self.assertEqual((a["pocet_minut"], a["zra_uhrn"], a["t_priemer"], a["t_min"], a["t_max"]),
                         ("60", "6", "2.95", "0", "5.9"))
        b = r[("2", "2026-01-10T00:00")]
        self.assertEqual((b["zra_uhrn"], b["t_priemer"]), ("0", ""))

    def test_opakovany_beh_nic_nemeni(self):
        self.naplni(po=375)
        self.beh()
        pred = self.odtlacok()
        self.beh()
        self.assertEqual(pred, self.odtlacok())
        self.assertIn("Stiahnutych 0 suborov", self.log[-1])

    def test_po_castiach_rovnako_ako_naraz(self):
        self.naplni(vypadok=range(70, 90))
        naraz = self.beh("naraz")
        for _ in range(40):
            casti = self.beh("casti", max_suborov=7)
        self.assertEqual(naraz, casti)

    def test_oneskorene_minuty_sa_doplnia(self):
        chyba = range(60, 100)
        self.naplni(vypadok=chyba)
        r = self.beh()
        k = ("2", "2026-01-10T00:00")
        self.assertEqual((r[k]["pocet_minut"], r[k]["zra_uhrn"]), ("20", ""))
        self.subor(D0 + dt.timedelta(minutes=500),
                   [(2, D0 + dt.timedelta(minutes=j), 0.2, None) for j in chyba])
        r = self.beh()
        self.assertEqual((r[k]["pocet_minut"], r[k]["zra_uhrn"]), ("60", "8"))

    def test_cela_oneskorena_hodina_sa_doplni(self):
        chyba = range(60, 120)
        self.naplni(vypadok=chyba)
        self.assertNotIn(("2", "2026-01-10T00:00"), self.beh())
        self.subor(D0 + dt.timedelta(minutes=3000),
                   [(2, D0 + dt.timedelta(minutes=j), 0.1, 1.0) for j in chyba])
        self.assertEqual(self.beh()[("2", "2026-01-10T00:00")]["zra_uhrn"], "6")

    def test_menej_uplny_zaznam_neprepise(self):
        self.naplni()
        pred = self.beh()
        self.subor(D0 + dt.timedelta(minutes=1000), [(1, D0, 9.0, 40.0)])
        self.assertEqual(pred, {k: v for k, v in self.beh().items()})

    def test_prerusenie_pred_ulozenim_stavu(self):
        self.naplni(vypadok=range(70, 90))
        dobre = self.beh("ok")
        povodna, zz.uloz_stav = zz.uloz_stav, lambda *a: (_ for _ in ()).throw(OSError("pad"))
        try:
            with self.assertRaises(OSError):
                self.beh()
        finally:
            zz.uloz_stav = povodna
        self.assertEqual(dobre, self.beh())

    def test_zmiznuty_den_a_medzera(self):
        self.naplni()
        pred = self.beh()
        for p in glob.glob(self.srv + "/*"):
            for f in glob.glob(p + "/*"):
                os.remove(f)
            os.rmdir(p)
        nov = D0 + dt.timedelta(days=40)
        self.subor(nov, [(1, nov, 0.0, 1.0)])
        r = self.beh()
        self.assertTrue(any("medzera" in x for x in self.log))
        for k in pred:
            self.assertEqual(pred[k], r[k])

    def test_prazdne_a_chybne_zaznamy(self):
        self.naplni()
        self.subor(D0 + dt.timedelta(minutes=700), [])
        p = os.path.join(self.srv, D0.strftime("%Y%m%d"))
        with open(p + "/aps1min - x.json", "w") as f:
            json.dump({"data": [{"ind_zra": None, "minuta": "2026-01-09T23:00:00"}, {"ind_zra": 3}, {"ind_zra": 3, "minuta": "xx"}]}, f)
        self.assertEqual(len(self.beh()), 12)

    def test_zaporne_zrazky_a_chybne_datumy(self):
        self.naplni()
        self.beh("bez")
        self.subor(D0 + dt.timedelta(minutes=701),
                   [(5, D0 + dt.timedelta(minutes=j), -7.0 if j == 3 else 0.1, 1.0) for j in range(60)]
                   + [(9, dt.datetime(2000, 1, 1), 0.0, 1.0), (9, dt.datetime(2030, 1, 1), 0.0, 1.0)])
        r = self.beh("s")
        self.assertEqual(len(r), 13)
        self.assertEqual(r[("5", "2026-01-09T23:00")]["zra_uhrn"], "5.9")

    def test_poskodeny_subor_nezastavi_zber(self):
        self.naplni()
        f = sorted(glob.glob(self.srv + "/*/*"))[3]
        with open(f, "rb") as h:
            dobry = h.read()
        with open(f, "wb") as h:
            h.write(dobry[:50])
        k = ("1", "2026-01-09T23:00")
        self.assertEqual(self.beh()[k]["pocet_minut"], "55")
        with open(f, "wb") as h:
            h.write(dobry)
        self.assertEqual(self.beh()[k]["pocet_minut"], "60")


if __name__ == "__main__":
    unittest.main()
