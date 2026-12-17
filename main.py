
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AlphaBot Gateway
Lit le groupe Telegram d'AlphaBot, reconnait signaux / BE / modif SL-TP / cloture,
bloque les doublons (SQLite persistant) et depose des commandes pour l'EA MT5.

    python main.py          -> production (Render ou PC)
    python main.py --test   -> tests hors ligne
"""
import asyncio
import hashlib
import logging
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from logging.handlers import RotatingFileHandler
from pathlib import Path

# ============================== CONFIG ==============================
API_ID = int(os.environ.get("API_ID") or 0)
API_HASH = os.environ.get("API_HASH", "")
GROUP = int(os.environ.get("GROUP", "-1003612048875"))
SESSION = "alphabot_session"

# Dossier "Common\Files\alphabot" de MT5 (celui que lit l'EA)
_od = os.environ.get("ALPHABOT_DIR") or ("/tmp/alphabot" if os.environ.get("RENDER") else "")
OUT_DIR = Path(_od) if _od else Path(os.environ.get("APPDATA", ".")) / "MetaQuotes" / "Terminal" / "Common" / "Files" / "alphabot"
DB_PATH = os.environ.get("DB_PATH") or ("/tmp/gateway.db" if os.environ.get("RENDER") else "gateway.db")

LOT_CAP = float(os.environ.get("LOT_CAP") or 0)   # >0 : plafonne le lot du signal (tests Demo)
FOLLOW_BOT_RISK = os.environ.get("FOLLOW_BOT_RISK", "1") != "0"   # le risque ($) ecrit dans le signal du bot prime sur /risk
RISK_CAP = float(os.environ.get("RISK_CAP") or 0)                # >0 : plafond de securite en $ par trade, quoi que dise le bot
FIRE = os.environ.get("FIRE", "\U0001F525")                       # emoji anime envoye en reponse apres un TP
DUP_NOTES = os.environ.get("DUP_NOTES", "1") == "1"   # 1 = explique dans le groupe chaque doublon / refus (0 = silence)
DEDUP_WINDOW_H = 24      # meme contenu de signal dans cette fenetre = doublon
TP_PICK = 1              # si le signal contient TP1/TP2/TP3 : lequel envoyer a l'EA
POLL_SEC = 45            # filet de securite : relit les derniers messages (reconnexion)
BACKLOG = 25             # nombre de messages relus a chaque passage
DEFAULT_WIDEN = 10.0     # % dont l'EA elargit le SL apres un reject (modifiable via /widen)
MAX_RETRY = 3            # nb max de nouvelles tentatives de l'EA apres reject
REPORT_GROUP = int(os.environ.get("REPORT_GROUP", "-5216516379"))   # groupe qui recoit les infos du compte + le journal de l'EA
ACCOUNT_REPORT_MIN = 60      # rapport automatique du compte toutes les X minutes
ACCOUNT_STALE_SEC = 300      # si l'EA n'a pas mis a jour account.txt depuis X s : alerte
BROKER_NAME = "Exness"
RISK_TOL = 5.0               # tolerance sur le risque en $ (risque 50 => accepte entre 45 et 55)
UNCONSUMED_SEC = 60          # commande non lue par l'EA depuis X s => alerte dans le groupe
REBUILD_N = 120             # demarrage a froid : nb de messages rejoues pour reconstruire la base
FRESH_SEC = 90               # messages plus recents que ca : laisses au traitement normal (envoyes a l'EA)
FORWARD_EA_EVENTS = False    # ancien journal events.log (remplace par les rapports de l'EA)  # renvoie le journal de l'EA dans tes "Messages enregistres" Telegram
# --- Garde-fous anti-rafale (ne plus jamais ouvrir 10 trades du meme setup) ---
CLUSTER_MIN = 30         # fenetre (min) : meme symbole + meme sens deja suivi = pas de 2e entree
CLUSTER_PCT = 0.15       # ecart d'entree (%) en dessous duquel c'est le "meme setup"
MAX_OPEN_PER_SYMBOL = 10  # nb max de signaux actifs par symbole (tous sens)
MAX_OPEN_TOTAL = 240       # nb max de signaux actifs au total
BURST_N = 9999              # si BURST_N entrees ou plus en BURST_SEC secondes => coupe-circuit /stop automatique
BURST_SEC = 120
# ====================================================================

log = logging.getLogger("gateway")
BOT_MEDIA = {}   # msg_id -> photo du bot AlphaBot (reutilisee telle quelle dans le groupe de rapports)

SCHEMA = """
CREATE TABLE IF NOT EXISTS signals(
  signal_id TEXT PRIMARY KEY, msg_id INTEGER UNIQUE, reply_to INTEGER,
  symbol TEXT, side TEXT, fingerprint TEXT, entry REAL, sl REAL, tp REAL, lot REAL,
  status TEXT, ts REAL, raw TEXT);
CREATE INDEX IF NOT EXISTS ix_fp ON signals(fingerprint, ts);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS events(
  event_id TEXT PRIMARY KEY, signal_id TEXT, kind TEXT, msg_id INTEGER, ts REAL);
"""


def open_db(path):
    db = sqlite3.connect(str(path), check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db


def fp(*parts):
    return hashlib.sha256("|".join(str(p) for p in parts).encode()).hexdigest()[:16]


# ============================== REGLAGES / COMMANDES ==============================
DEFAULTS = {"enabled": "1", "risk": "0", "widen": str(DEFAULT_WIDEN), "belock": "1", "berr": "2"}


def get_settings(db):
    s = dict(DEFAULTS)
    for r in db.execute("SELECT key, value FROM settings"):
        s[r["key"]] = r["value"]
    return {"enabled": s["enabled"] == "1", "risk": float(s["risk"]), "belock": float(s["belock"]), "berr": float(s["berr"]),
            "widen": float(s["widen"])}


def set_setting(db, key, value):
    db.execute("INSERT INTO settings VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
               (key, str(value)))
    db.commit()


def describe(st):
    sizing = f"risque {st['risk']:g} $ par trade" if st["risk"] > 0 else "lot du signal (aucun risque defini)"
    auto = (f"BE auto : l'EA met le BE+ a RR{st['berr']:g} sans attendre le bot"
            if st["berr"] > 0 else "BE auto : desactive (BE sur message du bot seulement)")
    return (f"Etat : {'ACTIF' if st['enabled'] else 'EN PAUSE'}\n"
            f"Taille : {sizing}\nBE+ : profit minimum {st['belock']:g} $ apres frais\n{auto}\nElargissement SL si reject : {st['widen']}% (max {MAX_RETRY} essais)")


HELP = ("Commandes :\n"
        "/stop : plus de nouvelles entrees (positions ouvertes conservees)\n"
        "/start : reprend les entrees\n"
        "/risk 50 : risque de 50 $ par trade (l'EA calcule le lot)\n"
        "/auto : annule le risque, reprend le lot du signal\n"
        "/widen 10 : SL elargi de 10% maximum au total (spread / reject)\n"
        "/berr 2 : BE automatique quand le prix atteint RR2 (0 = seulement sur message du bot)\n"
        "/be 1 : BE+ = au moins 1 $ de profit apres frais (0 = BE pur)\n"
        "/ping : teste la liaison avec l'EA (sans trader)\n"
        "/status : etat actuel\n"
        "/account : envoie les infos du compte dans le groupe")


def handle_control(db, out_dir, text):
    """Commande Telegram ecrite dans 'Messages enregistres'. Renvoie le texte de reponse."""
    parts = text.strip().split()
    cmd = parts[0].lower().split("@")[0]
    arg = None
    if len(parts) > 1:
        try:
            arg = to_f(parts[1])
        except ValueError:
            return "Valeur invalide."

    def ctrl(action, value=""):
        emit(out_dir, {"id": fp("CTRL", action, value, time.time_ns()), "kind": "CTRL",
                       "action": action, "value": value, "ts": int(time.time())})

    if cmd == "/stop":
        set_setting(db, "enabled", 0); ctrl("STOP")
    elif cmd == "/start":
        set_setting(db, "enabled", 1); ctrl("START")
    elif cmd == "/risk":
        if arg is None or arg <= 0:
            return "Usage : /risk 50  (montant en $ par trade)"
        set_setting(db, "risk", arg); ctrl("RISK", arg)
    elif cmd == "/auto":
        set_setting(db, "risk", 0); ctrl("AUTO")
    elif cmd == "/berr":
        if arg is None or not (0 <= arg <= 20):
            return "Usage : /berr 2  (BE auto a RR2 ; 0 = desactive)"
        set_setting(db, "berr", arg); ctrl("BERR", arg)
    elif cmd == "/be":
        if arg is None or arg < 0:
            return "Usage : /be 1  (profit minimum en $ apres frais, 0 = BE pur)"
        set_setting(db, "belock", arg); ctrl("BELOCK", arg)
    elif cmd == "/widen":
        if arg is None or not (0 <= arg <= 50):
            return "Usage : /widen 10  (entre 0 et 50%)"
        set_setting(db, "widen", arg); ctrl("WIDEN", arg)
    elif cmd == "/ping":
        ctrl("PING")
        return "Ping envoyé à l'EA : sa réponse (joignable + prêt à trader ?) arrive dans le groupe."
    elif cmd == "/status":
        n = db.execute("SELECT COUNT(*) FROM signals WHERE status NOT IN ('CLOSED','SKIPPED')").fetchone()[0]
        return describe(get_settings(db)) + f"\nSignaux ouverts suivis : {n}"
    elif cmd in ("/help", "/aide"):
        return HELP
    else:
        return None
    return "OK.\n" + describe(get_settings(db))


# ============================== RAPPORT COMPTE ==============================
def read_account(out_dir):
    path = Path(out_dir) / "account.txt"
    if not path.exists():
        return None
    d = {"pos": []}
    for line in path.read_text(encoding="cp1252", errors="replace").splitlines():
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip()
        if k == "pos":
            d["pos"].append(v)
        else:
            d[k] = v
    return d


def format_account(d, now=None):
    now = now or time.time()

    def num(k, sign=False):
        try:
            return f"{float(d.get(k, 0)):{'+' if sign else ''},.2f}"
        except ValueError:
            return "?"

    cur = d.get("currency", "")
    try:
        age = now - float(d.get("ts", 0))
    except ValueError:
        age = 1e9
    lines = [f"Compte MT5 {d.get('login', '?')} ({d.get('server', '?')})",
             f"Solde : {num('balance')} {cur}",
             f"Equite : {num('equity')} {cur}",
             f"Profit flottant : {num('profit', True)} {cur}",
             f"Marge libre : {num('margin_free')} {cur}"]
    try:
        if float(d.get("margin_level", 0)) > 0:
            lines.append(f"Niveau de marge : {float(d['margin_level']):,.0f} %")
    except ValueError:
        pass
    lines.append(f"Positions ouvertes : {d.get('positions', len(d['pos']))}")
    for row in d["pos"]:
        try:
            sym, side, vol, pr = row.split(",")
            lines.append(f"  - {sym} {side} {vol} lot | {float(pr):+.2f}")
        except ValueError:
            lines.append("  - " + row)
    if d.get("ready") == "0":
        lines.append(f"⚠️ Trading BLOQUÉ : {d.get('ready_note', '?')}")
    if age > ACCOUNT_STALE_SEC:
        lines.append(f"ATTENTION : donnees vieilles de {int(age // 60)} min. MT5 ou l'EA ne repond plus ?")
    return "\n".join(lines)


# ============================== RAPPORTS DE L'EA ==============================
SKIP_REASONS = {
    "PAUSED": "Trading en pause (/stop)",
    "STALE": "Signal trop ancien : ignoré par sécurité",
    "NO_SYMBOL": "Symbole introuvable chez le broker",
    "SPREAD": "Spread trop large par rapport au SL",
    "ENTRY_FAR": "Prix actuel trop éloigné de l'entrée du signal",
    "SL_PASSED": "SL déjà dépassé",
    "SL_TOO_CLOSE": "SL trop proche (spread + stops level) : élargissement nécessaire au-delà de la limite",
    "TP_TOO_CLOSE": "TP trop proche ou déjà dépassé",
    "RISK_LOT": "Risque demandé impossible à respecter (tolérance / pas de lot du broker)",
    "NO_PRICE": "Pas de cotation",
    "SYMBOL_BUSY": "Une position est déjà ouverte sur ce symbole (une seule à la fois)",
    "NOT_READY": "EA joignable mais le trading est bloqué côté MT5",
    "MARKET_CLOSED": "Symbole non tradable (marché fermé ?)",
}


def read_kv(path):
    d = {}
    for line in Path(path).read_text(encoding="cp1252", errors="replace").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            if k.strip() == "bar":
                d.setdefault("bars", []).append(v.strip())
            else:
                d[k.strip()] = v.strip()
    return d


def _px(r, key):
    try:
        return f"{float(r[key]):.{int(r.get('digits', 2))}f}"
    except (KeyError, ValueError):
        return "?"


def _n(r, key, nd=2):
    try:
        return f"{float(r[key]):,.{nd}f}"
    except (KeyError, ValueError):
        return "?"


def _ready_line(r):
    if r.get("ready") == "0":
        return f"⚠️ Trading BLOQUÉ : {r.get('note', '?')}"
    if r.get("ready") == "1":
        return "Prêt à trader ✅ (broker connecté, Algo Trading actif)"
    return ""


def format_report(r):
    k = r.get("kind", "")
    sym, side = r.get("symbol", "?"), r.get("side", "")
    sd = {"BUY": "ACHAT", "SELL": "VENTE"}.get(side, side)
    head = f"{sym} {sd}".strip()
    B = BROKER_NAME
    if k == "GW_NOTE":
        return "⚠️ " + r.get("note", "").replace(" | ", "\n")
    if k == "OPENED":
        out = [f"{'🟢' if side == 'BUY' else '🔴'} {head} ouvert sur {B}",
               f"Entrée : {_px(r, 'fill')} (signal {_px(r, 'signal_entry')})",
               f"SL : {_px(r, 'sl')}   |   TP : {_px(r, 'tp')}",
               f"Lot : {_n(r, 'lot')}   |   Risque : {_n(r, 'risk')} $ (cible {_n(r, 'risk_target', 0)} $)",
               f"Spread : {_px(r, 'spread')}   |   RR : 1:{_n(r, 'rr')}"]
        try:
            if float(r.get("widen_pct", 0)) > 0:
                out.append(f"SL élargi de {float(r['widen_pct']):.1f} % (signal : {_px(r, 'sl_signal')}) "
                           f"- tentative {r.get('attempts', '?')}")
        except ValueError:
            pass
        try:
            if float(r.get("be_rr", 0)) > 0:
                out.append(f"BE+ automatique à RR{float(r['be_rr']):g} (prix {_px(r, 'be_trigger')})")
        except ValueError:
            pass
        out.append("SL/TP vérifiés sur le compte ✅" if r.get("verified") == "1"
                   else "⚠️ SL/TP NON confirmés sur le compte : vérifie MT5 !")
        return "\n".join(out)
    if k == "SKIPPED":
        why = SKIP_REASONS.get(r.get("reason", ""), r.get("reason", "?"))
        extra = f"\nSpread : {_px(r, 'spread')}" if r.get("reason") == "SPREAD" else ""
        if r.get("reason") in ("NOT_READY", "MARKET_CLOSED", "NO_PRICE", "NO_SYMBOL", "ENTRY_FAR") and r.get("note"):
            extra = f"\nDétail : {r['note']}"
        return f"⛔ Signal {head} NON pris sur {B}\nRaison : {why}{extra}"
    if k == "FAILED":
        return (f"❌ Ordre {head} refusé sur {B} après {r.get('attempts', '?')} essai(s)\n"
                f"Broker : {r.get('note', '?')}")
    if k == "BE_TRIGGER":
        return (f"🎯 RR{_n(r, 'rr', 1)} atteint sur {head} (prix {_px(r, 'price')}) → BE+ automatique en cours "
                f"(sans attendre le bot)")
    if k == "BE_OK":
        return (("🤖 BE automatique " if r.get("auto") == "1" else "") + f"🔒 BE+ appliqué sur {B} ✅\n{head} | SL {_px(r, 'old_sl')} → {_px(r, 'new_sl')} "
                f"(entrée {_px(r, 'open')})\nProfit minimum garanti ≈ {_n(r, 'lock')} $ après frais "
                f"(frais estimés {_n(r, 'fees')} $)\nVérifié 2 fois (écriture + relecture)")
    if k == "BE_ALREADY":
        return f"🔒 {head} : SL déjà au BE+ ou mieux ({_px(r, 'new_sl')}) sur {B} ✅"
    if k == "BE_FALLBACK":
        return (f"🛡 {head} : BE+ ({_px(r, 'be_target')}) pas encore possible (prix trop proche / stops level).\n"
                f"SL placé au plus proche autorisé : {_px(r, 'new_sl')}.\n"
                "L'EA le remonte automatiquement au BE+ dès que c'est possible.")
    if k == "BE_CLOSED":
        return (f"✅ {head} clôturé au marché sur {B} : SL au BE+ impossible (stops level) mais profit net "
                f"≥ minimum.\nRésultat : {_n(r, 'profit')} $")
    if k == "BE_PENDING":
        return (f"⏳ BE+ en cours sur {head} : {r.get('note', '?')}.\n"
                "L'EA réessaie chaque seconde en adaptant le niveau (aucune action de ta part).")
    if k == "BE_FAILED":
        return f"🚨 BE+ non appliqué sur {head} ({B}) : {r.get('note', '')}"
    if k == "BE_GONE":
        return "ℹ️ BE demandé mais la position est déjà fermée."
    if k == "MOD_OK":
        return (f"✏️ {head} modifié sur {B} ✅\nSL {_px(r, 'old_sl')} → {_px(r, 'new_sl')} | "
                f"TP {_px(r, 'old_tp')} → {_px(r, 'new_tp')}")
    if k == "MOD_FAILED":
        return f"🚨 Modification SL/TP échouée sur {head} ({B}) : {r.get('note', '')}"
    if k == "CLOSE_OK":
        why = f" ({r['why']})" if r.get("why") else ""
        return f"✅ {head} clôturé sur {B}{why} | résultat {_n(r, 'profit')} $"
    if k == "CLOSE_FAILED":
        return f"🚨 Clôture échouée sur {head} ({B}) : {r.get('note', '')}"
    if k == "NOTFOUND":
        return f"ℹ️ {r.get('cmd', '?')} reçu pour {sym} mais aucune position correspondante (signal non pris ?)."
    if k == "CTRL":
        if r.get("action") == "PING":
            return "🏓 EA joignable ✅\n" + _ready_line(r)
        return (f"⚙️ EA : {r.get('action', '?')} {r.get('value', '')} reçu - "
                f"trading {'ACTIF' if r.get('enabled') == '1' else 'EN PAUSE'}\n" + _ready_line(r)).strip()
    if k == "EA_START":
        return f"🟢 EA démarré sur le compte {r.get('login', '?')} ({B})\n" + _ready_line(r)
    return f"{k} {r}"


def _font(size, bold=False):
    from PIL import ImageFont
    names = ["arialbd.ttf", "DejaVuSans-Bold.ttf"] if bold else ["arial.ttf", "DejaVuSans.ttf"]
    for n in names:
        try:
            return ImageFont.truetype(n, size)
        except Exception:
            pass
    try:
        return ImageFont.load_default(size)
    except TypeError:
        return ImageFont.load_default()


def render_card(r, path):
    """Image : fiche du trade + echelle des niveaux TP / entree / SL. False si Pillow absent."""
    try:
        from PIL import Image, ImageDraw
    except ImportError:
        return False
    try:
        W, H = 1000, 600
        buy = r.get("side") == "BUY"
        acc = "#22c55e" if buy else "#ef4444"
        img = Image.new("RGB", (W, H), "#0f172a")
        d = ImageDraw.Draw(img)
        d.rectangle([0, 0, W, 90], fill=acc)
        d.text((30, 20), f"{'ACHAT' if buy else 'VENTE'}  {r.get('symbol', '')}", font=_font(46, True), fill="#0f172a")
        d.text((W - 230, 30), BROKER_NAME, font=_font(36, True), fill="#0f172a")
        rows = [("Entrée", _px(r, "fill")), ("Stop Loss", _px(r, "sl")), ("Take Profit", _px(r, "tp")),
                ("Spread", _px(r, "spread")), ("Lot", _n(r, "lot")),
                ("Risque", f"{_n(r, 'risk')} $  (cible {_n(r, 'risk_target', 0)} $)"), ("RR", f"1 : {_n(r, 'rr')}")]
        y = 120
        for lab, val in rows:
            d.text((30, y), lab, font=_font(26), fill="#94a3b8")
            d.text((235, y), val, font=_font(30, True), fill="#f8fafc")
            y += 58
        if r.get("verified") == "1":
            d.text((30, y + 5), "SL/TP vérifiés sur le compte", font=_font(24), fill="#22c55e")
        try:
            fill, sl, tp = float(r["fill"]), float(r["sl"]), float(r["tp"])
            sls = float(r.get("sl_signal", sl))
            spread = float(r.get("spread", 0))
        except (KeyError, ValueError):
            img.save(path)
            return True
        lv = [fill, sl, tp, sls]
        hi, lo = max(lv), min(lv)
        pad = (hi - lo) * 0.15 or 1.0
        hi, lo = hi + pad, lo - pad
        top, bot, x0, x1 = 130, 540, 640, 960
        Y = lambda v: top + (hi - v) / (hi - lo) * (bot - top)
        d.line([x0, top, x0, bot], fill="#334155", width=3)
        sh = max(8.0, abs(Y(fill + spread) - Y(fill)))
        d.rectangle([x0, Y(fill) - sh / 2, x1, Y(fill) + sh / 2], fill="#f59e0b")
        for val, col, lab in ((tp, "#22c55e", "TP"), (fill, "#f8fafc", "Entrée"), (sl, "#ef4444", "SL")):
            yy = Y(val)
            d.line([x0, yy, x1, yy], fill=col, width=4)
            d.text((x0 + 10, yy - 34), f"{lab}  {_px(r, {'TP': 'tp', 'Entrée': 'fill', 'SL': 'sl'}[lab])}",
                   font=_font(24, True), fill=col)
        if abs(sls - sl) > 1e-12:
            yy = Y(sls)
            for xx in range(x0, x1, 24):
                d.line([xx, yy, xx + 12, yy], fill="#94a3b8", width=2)
            d.text((x0 + 10, yy + 4), f"SL signal {_px(r, 'sl_signal')}", font=_font(20), fill="#94a3b8")
        d.text((x0 + 10, Y(fill) + sh / 2 + 4), "bande = spread", font=_font(18), fill="#f59e0b")
        img.save(path)
        return True
    except Exception as e:
        log.warning("render_card: %s", e)
        return False


# ============================== IMAGES "TRADING" ==============================
CARD_KINDS = {"SIGNAL", "OPENED", "RR_HIT", "TP_HIT", "SL_HIT", "BE_HIT", "CLOSE_OK"}
RESULT_CARDS = os.environ.get("RESULT_CARDS", "0") != "0"   # 0 = pas de carte issue des messages du bot (si l'EA envoie deja RR/TP/SL)


def _fnum(r, *keys):
    for k in keys:
        try:
            if r.get(k) not in (None, ""):
                return float(r[k])
        except (TypeError, ValueError):
            pass
    return None


def _bars(r):
    out = []
    for b in r.get("bars", []) or []:
        try:
            o, h, l, c = (float(x) for x in b.split(","))
            out.append((o, h, l, c))
        except ValueError:
            pass
    return out[-60:]


def _badge(r):
    k, n = r.get("kind", ""), r.get("rr", "")
    res = _fnum(r, "result_r")
    rs = f"{res:+.1f}R" if res is not None else ""
    try:
        n = f"{float(n):g}"
    except ValueError:
        pass
    return {"SIGNAL": ("SIGNAL REÇU", "#38bdf8"),
            "OPENED": ("POSITION OUVERTE", "#38bdf8"),
            "RR_HIT": (f"RR{n} ATTEINT", "#f59e0b"),
            "TP_HIT": (f"TAKE PROFIT  {rs}".strip(), "#22c55e"),
            "SL_HIT": (f"STOP LOSS  {rs}".strip(), "#ef4444"),
            "BE_HIT": (f"BREAK-EVEN  {rs}".strip(), "#94a3b8"),
            "CLOSE_OK": (f"CLÔTURÉ  {rs}".strip(), "#64748b")}.get(k, (k, "#94a3b8"))


def render_trade_card(r, path):
    """Image style plateforme de trading : bougies (si l'EA les fournit), zones gain/perte,
    niveaux Entree / SL / RR1 / RR2 / TP avec etiquettes de prix. False si Pillow absent ou erreur."""
    try:
        from PIL import Image, ImageDraw
    except ImportError:
        return False
    try:
        entry, sl, tp = _fnum(r, "fill", "entry"), _fnum(r, "sl"), _fnum(r, "tp")
        if None in (entry, sl, tp) or entry == sl:
            return False
        buy = r.get("side") == "BUY"
        sgn = 1 if buy else -1
        try:
            dg = int(r.get("digits", 2))
        except ValueError:
            dg = 2
        fmt = lambda v: f"{v:,.{dg}f}".replace(",", " ")
        risk = abs(entry - sl)
        tp_rr = abs(tp - entry) / risk
        kind = r.get("kind", "")
        rr_hit = 0
        try:
            rr_hit = int(float(r.get("rr", 0))) if kind == "RR_HIT" else (99 if kind == "TP_HIT" else int(float(r.get("reached", 0))))
        except ValueError:
            pass
        BG, PANEL, GRID, TXT, MUT = "#ffffff", "#f8fafc", "#e2e8f0", "#1e293b", "#64748b"   # theme clair, comme les images du bot
        GRN, RED, AMB = "#22c55e", "#ef4444", "#f59e0b"
        W, H = 1200, 790
        img = Image.new("RGB", (W, H), BG)
        d = ImageDraw.Draw(img)
        side_col = GRN if buy else RED
        # ---- en-tete
        d.rounded_rectangle([40, 26, 190, 80], 12, fill=side_col)
        f28 = _font(28, True)
        t = "ACHAT" if buy else "VENTE"
        d.text((115 - d.textlength(t, font=f28) / 2, 38), t, font=f28, fill=BG)
        d.text((212, 18), r.get("symbol", ""), font=_font(46, True), fill=TXT)
        sub = " · ".join(x for x in (r.get("tf", ""), (r.get("setup", "") or "")[:44]) if x)
        if sub:
            d.text((214, 72), sub, font=_font(22), fill=MUT)
        label, col = _badge(r)
        fb = _font(30, True)
        bw = d.textlength(label, font=fb) + 56
        d.rounded_rectangle([W - 40 - bw, 24, W - 40, 80], 28, fill=col)
        d.text((W - 40 - bw + 28, 35), label, font=fb, fill=BG)
        src = "COMPTE " + BROKER_NAME.upper() if r.get("src") != "bot" else "SIGNAL ALPHABOT"
        fs = _font(18, True)
        d.text((W - 40 - d.textlength(src, font=fs), 90), src, font=fs, fill=MUT)
        # ---- zone graphique
        px0, px1, top, bot = 40, 925, 130, 640
        d.rounded_rectangle([px0 - 10, top - 14, W - 28, bot + 14], 16, fill=PANEL)
        levels = [(tp, "TP", GRN, rr_hit >= 99), (entry, "ENTRÉE", "#1e293b", True), (sl, "SL", RED, kind == "SL_HIT")]
        for n in (1, 2, 3, 4):
            if n * risk < abs(tp - entry) - risk * 0.05:
                levels.append((entry + sgn * n * risk, f"RR{n}", AMB, rr_hit >= n))
        bars = _bars(r)
        vals = [v for v, *_ in levels] + [x for b in bars for x in (b[1], b[2])]
        hi, lo = max(vals), min(vals)
        pad = (hi - lo) * 0.08 or 1.0
        hi, lo = hi + pad, lo - pad
        Y = lambda v: top + (hi - v) / (hi - lo) * (bot - top)
        for i in range(1, 6):                                   # grille
            yy = top + i * (bot - top) / 6
            d.line([px0, yy, px1, yy], fill=GRID, width=1)
        ov = Image.new("RGBA", (W, H), (0, 0, 0, 0))            # zones gain / perte translucides
        od = ImageDraw.Draw(ov)
        od.rectangle([px0, min(Y(tp), Y(entry)), px1, max(Y(tp), Y(entry))], fill=(34, 197, 94, 46))
        od.rectangle([px0, min(Y(sl), Y(entry)), px1, max(Y(sl), Y(entry))], fill=(239, 68, 68, 46))
        img = Image.alpha_composite(img.convert("RGBA"), ov).convert("RGB")
        d = ImageDraw.Draw(img)
        if bars:                                                # bougies
            slot = (px1 - px0 - 30) / len(bars)
            bw2 = max(2.0, slot * 0.62)
            for i, (o, h, l, c) in enumerate(bars):
                x = px0 + 15 + slot * (i + 0.5)
                cc = GRN if c >= o else RED
                d.line([x, Y(h), x, Y(l)], fill=cc, width=2)
                y1, y2 = sorted((Y(o), Y(c)))
                d.rectangle([x - bw2 / 2, y1, x + bw2 / 2, max(y2, y1 + 2)], fill=cc)
        else:                                                   # sans bougies : fleche d'entree style "position"
            ax, ay = px0 + 50, Y(entry)
            tri = [(ax, ay - 16), (ax - 14, ay + 6), (ax + 14, ay + 6)] if buy else [(ax, ay + 16), (ax - 14, ay - 6), (ax + 14, ay - 6)]
            d.polygon(tri, fill=side_col)
        # ---- niveaux + etiquettes (anti-chevauchement)
        levels.sort(key=lambda x: Y(x[0]))
        ys, last = [], -99
        for v, *_ in levels:
            yy = max(Y(v), last + 38)
            ys.append(yy)
            last = yy
        fl = _font(20, True)
        for (v, lab, c, done), py in zip(levels, ys):
            y0 = Y(v)
            solid = lab in ("TP", "ENTRÉE", "SL") or done
            if solid:
                d.line([px0, y0, px1, y0], fill=c, width=3)
            else:
                for xx in range(px0, px1, 22):
                    d.line([xx, y0, xx + 11, y0], fill=c, width=2)
            d.line([px1, y0, 941, py], fill=c, width=2)
            d.rounded_rectangle([941, py - 17, W - 38, py + 17], 9, fill=c)
            d.text((951, py - 14), f"{lab} {fmt(v)}", font=fl, fill=BG)
            if done and lab != "ENTRÉE":                        # pastille "atteint"
                cx = px1 - 36
                d.ellipse([cx - 14, y0 - 14, cx + 14, y0 + 14], fill=c)
                d.line([cx - 7, y0, cx - 2, y0 + 6, cx + 8, y0 - 6], fill=BG, width=4)
            if lab == "SL" and kind == "SL_HIT":
                cx = px1 - 36
                d.line([cx - 6, y0 - 6, cx + 6, y0 + 6], fill=BG, width=4)
                d.line([cx - 6, y0 + 6, cx + 6, y0 - 6], fill=BG, width=4)
            if lab == "ENTRÉE" and kind == "BE_HIT":
                cx = px1 - 36
                d.ellipse([cx - 14, y0 - 14, cx + 14, y0 + 14], fill=c)
                d.line([cx - 7, y0, cx + 7, y0], fill=BG, width=4)
        # ---- bandeau de chiffres
        res = _fnum(r, "result_r")
        boxes = [("ENTRÉE", fmt(entry), TXT), ("STOP LOSS", fmt(sl), RED), ("TAKE PROFIT", fmt(tp), GRN)]
        lot = _fnum(r, "lot")
        boxes.append(("LOT", f"{lot:g}" if lot else "—", TXT))
        if kind in ("TP_HIT", "SL_HIT", "BE_HIT", "CLOSE_OK") and res is not None:
            boxes.append(("RÉSULTAT", f"{res:+.1f} R", GRN if res > 0 else (RED if res < 0 else MUT)))
        else:
            boxes.append(("RISQUE / GAIN", f"1 : {tp_rr:.1f}", AMB))
        bwid, gap = (W - 80 - 4 * 14) / 5, 14
        for i, (lab, val, c) in enumerate(boxes):
            x = 40 + i * (bwid + gap)
            d.rounded_rectangle([x, 672, x + bwid, 748], 14, fill=PANEL)
            d.text((x + 16, 680), lab, font=_font(17, True), fill=MUT)
            d.text((x + 16, 706), val, font=_font(31, True), fill=c)
        d.text((40, 760), "AlphaBot Gateway", font=_font(16), fill=MUT)
        bal = _fnum(r, "balance")                               # solde reel du compte MT5, dessine sur l'image
        if bal is not None:
            cur = r.get("currency", "")
            eq = _fnum(r, "equity")
            tb = f"SOLDE {bal:,.2f} {cur}".replace(",", " ") + (f"   ·   ÉQUITÉ {eq:,.2f}".replace(",", " ") if eq is not None else "")
            fbal = _font(20, True)
            d.text(((W - d.textlength(tb, font=fbal)) / 2, 756), tb, font=fbal, fill=TXT)
        ts = time.strftime("%d/%m/%Y %H:%M UTC", time.gmtime())
        d.text((W - 40 - d.textlength(ts, font=_font(16)), 760), ts, font=_font(16), fill=MUT)
        img.save(path)
        return True
    except Exception as e:
        log.warning("render_trade_card: %s", e)
        return False


def card_caption(r):
    k = r.get("kind", "")
    sym, side = r.get("symbol", "?"), {"BUY": "ACHAT", "SELL": "VENTE"}.get(r.get("side", ""), r.get("side", ""))
    head = f"{sym} {side}".strip()
    res = _fnum(r, "result_r")
    rs = f" ({res:+.1f}R)" if res is not None else ""
    src = "signal AlphaBot" if r.get("src") == "bot" else BROKER_NAME
    lvl = f"Entrée {_px(r, 'entry')} · SL {_px(r, 'sl')} · TP {_px(r, 'tp')}"
    if k == "SIGNAL":
        lot = _fnum(r, "lot")
        return (f"📡 Signal reçu — {head} {r.get('tf', '')} [{src}]\n{lvl}" + (f" · Lot {lot:g}" if lot else "")
                + "\nTransmis à l'EA : réponse (ouvert / refusé + raison) dans le groupe.")
    if k == "RR_HIT":
        return f"🟡 RR{r.get('rr', '?')} atteint — {head} [{src}]\n{lvl}"
    if k == "TP_HIT":
        return f"🎯 TP touché — {head}{rs} [{src}]\n{lvl}"
    if k == "SL_HIT":
        return f"🔴 SL touché — {head}{rs} [{src}]\n{lvl}"
    if k == "BE_HIT":
        return f"🟰 BE touché — {head}{rs} [{src}]\n{lvl}"
    return None


def signal_meta(raw):
    first = (raw or "").strip().splitlines()[0] if (raw or "").strip() else ""
    tf = re.search(r"\b([MHD]\d{1,2}|W1)\b", first)
    setup = first.split("\u2014", 1)[1].strip() if "\u2014" in first else ""
    rk = re.search(r"risque\s*" + NUM, raw or "", re.I)
    return {"tf": tf.group(1) if tf else "", "setup": setup, "risk": to_f(rk.group(1)) if rk else 0.0}


GW_NOTES = os.environ.get("GW_NOTES", "1") != "0"           # 0 = pas d'explications dans le groupe de rapports
SIGNAL_CARDS = os.environ.get("SIGNAL_CARDS", "1") != "0"   # 0 = pas de carte image a la reception d'un signal


def price_digits(*vals):
    digs = max(len(f"{v:.6f}".rstrip("0").split(".")[1]) for v in vals)
    e = vals[0]
    return max(2, digs) if e >= 100 else max(digs, 4 if e < 10 else 3)


def note_once(db, out_dir, msg_id, ts, key, text):
    """Explication dans le groupe de rapports, une seule fois par message (jamais rejouee apres un redemarrage)."""
    if not GW_NOTES:
        return
    eid = fp("NOTE", msg_id, key)
    try:
        db.execute("INSERT INTO events VALUES(?,?,?,?,?)", (eid, "", "NOTE", msg_id, ts))
        db.commit()
    except sqlite3.IntegrityError:
        return
    clean = " | ".join(text.replace("\r", "").split("\n")).encode("cp1252", "ignore").decode("cp1252")
    write_report(out_dir, {"kind": "GW_NOTE", "note": clean})


def write_report(out_dir, rep):
    rd = Path(out_dir) / "reports"
    rd.mkdir(parents=True, exist_ok=True)
    name = f"rep_gw_{time.time_ns():019d}_{fp(rep.get('signal_id', ''), rep.get('kind', ''), rep.get('rr', ''), time.time_ns())[:6]}.txt"
    tmp = rd / (name + ".tmp")
    tmp.write_text("\n".join(f"{k}={v}" for k, v in rep.items()) + "\n", encoding="cp1252", errors="replace")
    os.replace(tmp, rd / name)


def result_event(T):
    m = re.search(r"\bRR(\d)\s*\u2705", T)
    if m:
        return "RR_HIT", int(m.group(1))
    if re.search(r"\bTP\s*\u2705", T):
        return "TP_HIT", None
    if re.search(r"\bSL\s*\u274c", T):
        return "SL_HIT", None
    if "BE TOUCH" in T:
        return "BE_HIT", None
    return None, None


def bot_result_card(db, out_dir, msg_id, T, ts, ev, n):
    """Message de resultat d'AlphaBot (RR1 / RR2 / TP / SL / BE) -> carte image dans le groupe de rapports."""
    if not RESULT_CARDS:
        return
    sym, sd = find_symbol(T), find_side(T)
    if not sym:
        return
    if db.execute("SELECT 1 FROM events WHERE msg_id=? AND kind=?", (msg_id, ev)).fetchone():
        return                                                   # meme message relu (redemarrage / poll) : deja traite
    q = "SELECT * FROM signals WHERE symbol=? AND status='OPENED' AND ts>?"   # jamais de carte pour un trade non ouvert sur MT5
    a = [sym, ts - 48 * 3600]
    if sd:
        q += " AND side=?"
        a.append(sd)
    for row in db.execute(q + " ORDER BY ts ASC", a).fetchall():
        eid = fp("CARD", row["signal_id"], ev, n or 0)
        if db.execute("SELECT 1 FROM events WHERE event_id=?", (eid,)).fetchone():
            continue                                             # deja signale pour ce signal
        db.execute("INSERT INTO events VALUES(?,?,?,?,?)", (eid, row["signal_id"], ev, msg_id, ts))
        db.commit()
        rr = re.search(r"\(\s*([+-]?\d+(?:[.,]\d+)?)\s*R\s*\)", T)
        rep = {"kind": ev, "src": "bot", "msg_id": msg_id, "signal_id": row["signal_id"], "symbol": row["symbol"], "side": row["side"],
               "digits": price_digits(row["entry"], row["sl"], row["tp"]),
               "entry": row["entry"], "sl": row["sl"], "tp": row["tp"], "lot": row["lot"], **signal_meta(row["raw"])}
        if n:
            rep["rr"] = n
        if rr:
            rep["result_r"] = to_f(rr.group(1))
        elif ev == "BE_HIT":
            rep["result_r"] = 0.0
        write_report(out_dir, rep)
        return


def sync_status(db, r):
    """Etat REEL venu de l'EA (OPENED / SKIPPED / CLOSED) ; renvoie le signal_id concerne (ou None)."""
    if db is None:
        return None
    k = r.get("kind")
    new = {"OPENED": "OPENED", "SKIPPED": "SKIPPED", "FAILED": "SKIPPED",
           "TP_HIT": "CLOSED", "SL_HIT": "CLOSED", "BE_HIT": "CLOSED", "CLOSE_OK": "CLOSED", "BE_CLOSED": "CLOSED"}.get(k)
    sid = r.get("signal_id")
    if not sid and k not in ("EA_START", "CTRL", "GW_NOTE", "SIGNAL"):
        sym = find_symbol((r.get("symbol") or "").upper())
        frm = "RECEIVED" if k in ("OPENED", "SKIPPED", "FAILED") else "OPENED"
        row = db.execute("SELECT signal_id FROM signals WHERE symbol=? AND side=? AND status=? ORDER BY ts DESC LIMIT 1",
                         (sym, r.get("side"), frm)).fetchone() if sym else None
        if row is None and sym and frm == "OPENED":       # rapport sans sens : le plus ancien ouvert sur ce symbole
            row = db.execute("SELECT signal_id FROM signals WHERE symbol=? AND status='OPENED' ORDER BY ts ASC LIMIT 1", (sym,)).fetchone()
        sid = row["signal_id"] if row else None
    if sid and new:
        db.execute("UPDATE signals SET status=? WHERE signal_id=? AND status IN ('RECEIVED','OPENED')", (new, sid))
        db.commit()
    return sid


def get_rmsg(db, sid):
    r = db.execute("SELECT value FROM settings WHERE key=?", ("rm:" + sid,)).fetchone() if db and sid else None
    return int(r["value"]) if r else None


def set_rmsg(db, sid, mid):
    if db and sid and mid and get_rmsg(db, sid) is None:
        set_setting(db, "rm:" + sid, mid)


async def bot_photo(client, db, sid):
    """Image (avec bougies) jointe au signal d'origine, ou None."""
    row = db.execute("SELECT msg_id FROM signals WHERE signal_id=?", (sid,)).fetchone() if db and sid else None
    if not row:
        return None
    if row["msg_id"] in BOT_MEDIA:
        return BOT_MEDIA[row["msg_id"]]
    try:
        msg = await client.get_messages(GROUP, ids=row["msg_id"])
        return getattr(msg, "photo", None)
    except Exception as e:
        log.warning("bot_photo: %s", e)
        return None


async def forward_reports(client, db=None):
    rdir = OUT_DIR / "reports"
    while True:
        await asyncio.sleep(2)
        try:
            run_retries(db, OUT_DIR)
            files = sorted(rdir.glob("rep_*.txt")) if rdir.exists() else []
            for f in files:
                try:
                    r = read_kv(f)
                    kind = r.get("kind")
                    sid = sync_status(db, r)
                    if kind == "SKIPPED" and plan_retry(db, r, sid):
                        (rdir / "done").mkdir(exist_ok=True)
                        os.replace(f, rdir / "done" / f.name)          # pas de message "non pris" : on retente d'abord
                        continue
                    reply = get_rmsg(db, sid) if kind not in ("SIGNAL",) else None   # chaque rapport repond au message de SON signal
                    if kind in ("TP_HIT", "SL_HIT", "BE_HIT", "RR_HIT", "CLOSE_OK", "BE_OK") and not r.get("balance"):
                        acc = read_account(OUT_DIR)
                        if acc and acc.get("balance"):
                            r["balance"] = acc["balance"]                           # solde du compte apres l'evenement
                    text = card_caption(r) or format_report(r)
                    if kind in ("TP_HIT", "SL_HIT", "BE_HIT", "CLOSE_OK") and r.get("balance"):
                        if kind != "CLOSE_OK" and r.get("profit"):
                            text += f"\nRésultat net : {_n(r, 'profit')} {r.get('currency', '')}".rstrip()
                        text += f"\nSolde du compte : {_n(r, 'balance')} {r.get('currency', '')}".rstrip()
                        if r.get("equity"):
                            text += f"\nÉquité : {_n(r, 'equity')} | Positions ouvertes : {r.get('positions', '?')}"
                    media = BOT_MEDIA.get(int(r["msg_id"])) if str(r.get("msg_id", "")).isdigit() else None
                    m = None
                    if kind in CARD_KINDS and not _bars(r):        # pas de bougies cote EA : on reprend l'image du bot
                        media = media or await bot_photo(client, db, sid or r.get("signal_id"))
                    if media is not None and kind in CARD_KINDS and (kind == "SIGNAL" or not _bars(r)):
                        if kind == "OPENED":
                            text = format_report(r)
                        m = await client.send_file(REPORT_GROUP, media, caption=text, reply_to=reply)
                    elif kind in CARD_KINDS:
                        png = Path(tempfile.gettempdir()) / (f.stem + ".png")
                        if render_trade_card(r, png) or (kind == "OPENED" and render_card(r, png)):
                            if kind == "OPENED":
                                text = format_report(r)
                            m = await client.send_file(REPORT_GROUP, str(png), caption=text, reply_to=reply)
                            png.unlink(missing_ok=True)
                    if m is None:
                        m = await client.send_message(REPORT_GROUP, text, reply_to=reply)
                    if kind in ("SIGNAL", "OPENED"):
                        set_rmsg(db, sid or r.get("signal_id"), getattr(m, "id", None))
                    if kind == "TP_HIT" and FIRE:
                        await client.send_message(REPORT_GROUP, FIRE * 3, reply_to=reply or getattr(m, "id", None))
                except (OSError, ValueError) as e:      # fichier illisible : on ne bloque pas la file
                    log.warning("rapport %s illisible: %s", f.name, e)
                (rdir / "done").mkdir(exist_ok=True)
                os.replace(f, rdir / "done" / f.name)
        except Exception as e:
            log.warning("forward_reports: %s", e)


async def watch_unconsumed(client):
    """Filet de securite : une commande que l'EA n'a pas lue = MT5/EA arrete."""
    alerted = set()
    while True:
        await asyncio.sleep(15)
        try:
            for f in OUT_DIR.glob("cmd_*.txt"):
                age = time.time() - f.stat().st_mtime
                if age > UNCONSUMED_SEC and f.name not in alerted:
                    alerted.add(f.name)
                    try:
                        c = read_kv(f)
                    except OSError:
                        continue
                    await client.send_message(
                        REPORT_GROUP, f"🚨 Commande {c.get('kind', '?')} {c.get('symbol', '')} {c.get('side', '')} "
                                      f"NON prise en compte par l'EA depuis {int(age)} s.\n"
                                      f"MT5 ou l'EA est arrêté / déconnecté ? Vérifie le compte {BROKER_NAME}.")
        except Exception as e:
            log.warning("watch_unconsumed: %s", e)


# ============================== PARSEUR ==============================
# A ADAPTER si besoin au format exact des messages d'AlphaBot.
# Les messages non reconnus sont ecrits dans gateway.log ("NON RECONNU").

CCY = {"USD", "EUR", "GBP", "JPY", "CHF", "AUD", "NZD", "CAD", "XAU", "XAG",
       "SGD", "MXN", "ZAR", "NOK", "SEK", "PLN", "TRY", "BTC", "ETH"}
EXTRA = {"US30", "US500", "US100", "NAS100", "USTEC", "GER40", "GER30", "DE30", "DE40", "UK100", "SPX500", "JP225",
         "JPN225", "AUS200", "HK50", "FRA40", "ES35", "EU50", "STOXX50", "US2000", "DJ30", "USOIL", "UKOIL",
         "XTIUSD", "XBRUSD", "XPTUSD", "XPDUSD", "GOLD", "SILVER"}
EXTRA |= {x.strip().upper() for x in os.environ.get("EXTRA_SYMBOLS", "").split(",") if x.strip()}  # ajout sans toucher au code
NUM = (r"(\d{1,3}(?:[ \u00a0\u202f\u2009']\d{3})+(?:[.,]\d+)?(?!\d)"   # 3 650.25
       r"|\d{1,3}(?:,\d{3})+\.\d+"                                   # 3,650.25
       r"|\d+(?:[.,]\d+)?)")
SEP = r"[\s:=*\u279c>\u2192$@\-\u2013]*"
OPT = r"(?:\([^)]*\))?"
RE_SIDE = re.compile(r"\b(BUY|SELL|ACHAT|VENTE|LONG|SHORT)\b")
SIDE_MAP = {"BUY": "BUY", "ACHAT": "BUY", "LONG": "BUY",
            "SELL": "SELL", "VENTE": "SELL", "SHORT": "SELL"}
RE_BE = re.compile(r"\b(?:BE|BREAK\s*-?\s*EVEN|BREAKEVEN)\b")
RE_MODIF = re.compile(r"\b(MODIF\w*|UPDATE\w*|MOVE\w*|D[\u00c9E]PLAC\w*|NOUVEA\w*|NEW|AJUST\w*|SHIFT)\b")
RE_CLOSE = re.compile(r"\b(CLOSE|CLOSED|CL[\u00d4O]TUR\w*|FERM\w*)\b")


def to_f(s):
    s = re.sub(r"[\s']", "", s)
    if "," in s and "." in s:
        s = s.replace(",", "")
    else:
        s = s.replace(",", ".")
    return float(s)


def find_num(label, T):
    m = re.search(label + r"\s*" + OPT + SEP + NUM, T)
    return to_f(m.group(1)) if m else None


def _is_sym(t):
    return (t in EXTRA
            or (len(t) == 6 and t[:3] in CCY and t[3:] in CCY)
            or re.fullmatch(r"(BTC|ETH|SOL|XRP|LTC|BNB|DOGE|ADA)USD", t) is not None)


STOP_TOK = {"BUY", "SELL", "ACHAT", "VENTE", "LONG", "SHORT", "QML", "BOS", "CHOCH", "CRT", "SMC", "FVG", "SIGNAL",
            "SIGNALS", "MARCHE", "MARCH", "MARKET", "DIRECT", "LIMIT", "STOP", "ENTRY", "ENTREE", "NEW", "NOUVEAU", "PIN",
            "BAR", "PINBAR", "AVALEMENT", "REACTION", "ACTION", "ENGULFING", "ORDRE", "ORDER", "TRADE", "SETUP", "ALERTE",
            "ALERT", "SCALP", "SWING", "TEST", "VALIDE", "CONFIRME", "CONFIRMED", "PRISE", "POSITION", "OPEN", "LIVE",
            "RR", "TP", "SL", "BE", "LOT", "LOTS", "RISQUE", "RISK", "ARME", "TOUCHE", "FIXE", "PRIX", "PRICE", "GAGNANT"}
RE_TF = re.compile(r"(?:[MHDW]\d{1,2}|\d+[MHDW])")


def base_symbol(tok):
    """AUS200M -> AUS200 si on connait la base ; sinon le jeton tel quel (l'EA gere le suffixe broker)."""
    if not _is_sym(tok) and len(tok) >= 5 and tok[-1] in "MZC" and _is_sym(tok[:-1]):
        return tok[:-1]
    return tok


def generic_symbol(T):
    """Symbole quelconque (indice, matiere, action...) lu dans la premiere ligne du message,
    meme s'il n'est pas dans nos listes. Ignore les mots de strategie / timeframes."""
    first = next((l for l in T.splitlines() if l.strip()), "")
    cands = []
    for tok in re.findall(r"[A-Z][A-Z0-9_.#]{2,13}", first):
        tok = tok.strip("._#")
        if len(tok) < 3 or tok in STOP_TOK or RE_TF.fullmatch(tok):
            continue
        cands.append(tok)
    if not cands:
        return None
    for tok in cands:                     # on prefere un jeton avec chiffres (US30, AUS200, NAS100...)
        if re.search(r"\d", tok) and re.search(r"[A-Z]", tok):
            return base_symbol(tok)
    for tok in cands:
        if len(tok) >= 6:
            return base_symbol(tok)
    return base_symbol(cands[0])


def find_symbol(T):
    """Renvoie le symbole de BASE (sans suffixe broker : GBPUSDm, XAUUSDz, EURUSD_m -> EURUSD)."""
    T2 = re.sub(r"\b([A-Z]{3})\s*/\s*([A-Z]{3,4})\b", r"\1\2", T)
    for tok in re.findall(r"\b[A-Z0-9_]{4,10}\b", T2):
        t = tok[:-1] if tok.endswith("USDT") else tok
        for cut in (0, 1, 2):  # on tolere jusqu'a 2 caracteres de suffixe
            c = t[:len(t) - cut] if cut else t
            if len(c) >= 4 and _is_sym(c):
                return c
    # messages de resultat : "TP OK - SYMBOLE ACHAT" avec un symbole hors de nos listes
    m = re.search(r"[\u2014\u2013:-]\s*([A-Z][A-Z0-9]{2,11})\s+(?:BUY|SELL|ACHAT|VENTE|LONG|SHORT)\b", T2)
    if m and m.group(1) not in STOP_TOK and (re.search(r"\d", m.group(1)) or len(m.group(1)) == 6):
        return base_symbol(m.group(1))
    return None


def find_side(T):
    m = RE_SIDE.search(T)
    return SIDE_MAP[m.group(1)] if m else None


def find_tps(T):
    tps = {}
    for m in re.finditer(r"\bTP(\d)?(?!\d)\s*" + OPT + SEP + NUM, T):   # (?!\d) : "TP1 -" ne lit jamais le "1" comme prix
        idx = int(m.group(1)) if m.group(1) else len(tps) + 1
        tps.setdefault(idx, to_f(m.group(2)))
    if not tps:
        for m in re.finditer(r"TAKE\s*PROFIT\s*" + OPT + SEP + NUM, T):
            tps.setdefault(len(tps) + 1, to_f(m.group(1)))
    return tps


ENTRY_LABEL = r"(?:ENTR[\u00c9E]E|ENTRY|PRICE|PRIX|@)"


def parse_signal_ex(T):
    """Renvoie (signal, "") ou (None, raison). Accepte QML ACHAT / VENTE / BUY / SELL, TP1 ou TP2 ou TP,
    n'importe quel symbole (suffixe broker m, z... ou non), nombres avec espaces (3 646.80)."""
    side = find_side(T)
    sl = find_num(r"(?:STOP\s*LOSS|\bSL\b)", T)
    tps = find_tps(T)
    entry = find_num(ENTRY_LABEL, T) or 0.0
    sym = find_symbol(T) or generic_symbol(T)
    miss = []
    if not side:
        miss.append("sens introuvable (ACHAT / VENTE / BUY / SELL)")
    if not sym:
        miss.append("symbole non reconnu")
    if not sl:
        miss.append("SL introuvable")
    if not tps:
        miss.append("TP introuvable")
    if entry <= 0:
        miss.append("prix d'entree introuvable")
    if miss:
        return None, " ; ".join(miss)
    tp = tps.get(TP_PICK) or tps[min(tps)]
    lot = find_num(r"\bLOTS?\b", T) or 0.0
    if LOT_CAP > 0 and lot > LOT_CAP:
        lot = LOT_CAP
    ok = (sl < entry < tp) if side == "BUY" else (tp < entry < sl)
    if not ok:
        log.warning("Signal incoherent ignore: %s %s e=%s sl=%s tp=%s", side, sym, entry, sl, tp)
        need = "SL < entree < TP" if side == "BUY" else "TP < entree < SL"
        return None, f"prix incoherents pour un {'ACHAT' if side == 'BUY' else 'VENTE'} (il faut {need}) : entree {entry:g}, SL {sl:g}, TP {tp:g}"
    return {"symbol": sym, "side": side, "entry": entry, "sl": sl, "tp": tp, "lot": lot}, ""


def parse_signal(T):
    return parse_signal_ex(T)[0]


def signal_like(T):
    """Le message ressemble a un signal d'entree (sens + entree + SL + TP) : s'il n'est pas compris, on le dit."""
    return bool(find_side(T) and re.search(r"\b(?:SL|STOP\s*LOSS)\b", T) and re.search(r"\bTP\d?\b|TAKE\s*PROFIT", T)
                )


def parse_be(T):
    if len(T) > 400 or not RE_BE.search(T):
        return None
    clean = re.sub(r"\bR{1,2}\s*[:=]?\s*\d+(?:[.,]\d+)?", "", T)  # retire RR1, RR 2.5...
    m = re.search(r"(?:BE|BREAK\s*-?\s*EVEN|BREAKEVEN)\b[^\d\n]{0,20}?(\d{3,}(?:[.,]\d+)?|\d+[.,]\d+)", clean)
    return {"kind": "BE", "price": to_f(m.group(1)) if m else 0.0}


def parse_mod(T):
    if not RE_MODIF.search(T):
        return None
    sl = find_num(r"(?:STOP\s*LOSS|\bSL\b)", T)
    tps = find_tps(T)
    tp = tps.get(TP_PICK) or (tps[min(tps)] if tps else None)
    if not sl and not tp:
        return None
    return {"kind": "MOD", "sl": sl or 0.0, "tp": tp or 0.0}


def parse_close(T):
    return {"kind": "CLOSE"} if RE_CLOSE.search(T) else None


# ============================== COEUR ==============================
# Noms utilises par le bot -> noms Exness (le suffixe m / z reste gere par l'EA)
BROKER_SYMBOLS = {"NAS100": "USTEC", "US100": "USTEC", "SPX500": "US500", "GER40": "DE30", "DE40": "DE30", "GER30": "DE30", "FRA40": "FR40"}


def emit(out_dir, cmd):
    if cmd.get("symbol") in BROKER_SYMBOLS:
        cmd = {**cmd, "symbol": BROKER_SYMBOLS[cmd["symbol"]]}
    out_dir.mkdir(parents=True, exist_ok=True)
    name = f"cmd_{time.time_ns() // 1_000_000:013d}_{cmd['id']}.txt"
    tmp = out_dir / (name + ".tmp")
    tmp.write_text("\n".join(f"{k}={v}" for k, v in cmd.items()) + "\n",
                   encoding="ascii", errors="replace")
    os.replace(tmp, out_dir / name)  # ecriture atomique
    log.info("COMMANDE -> %s", {k: cmd[k] for k in ("kind", "signal_id", "symbol", "side", "price", "sl", "tp") if k in cmd})
    return cmd


RE_RECAP = re.compile(r"WINRATE|PROFIT\s*FACTOR|PAR ACTIF|R[\u00c9E]GLAGES ACTUELS|QML (?:GAGNANT|PERDANT)|SESSION (?:ASIE|LONDRES|NEW)")
RE_RESULT = re.compile(r"BE TOUCH|\bTP\s*\u2705|\bSL\s*\u274c")
RE_RR_OK = re.compile(r"\bRR\d\s*\u2705")


def mark_closed(db, T, ts):
    sym, sd = find_symbol(T), find_side(T)
    if not sym:
        return
    q = "SELECT signal_id FROM signals WHERE symbol=? AND status NOT IN ('CLOSED','SKIPPED') AND ts>?"
    a = [sym, ts - 48 * 3600]
    if sd:
        q += " AND side=?"
        a.append(sd)
    r = db.execute(q + " ORDER BY ts ASC LIMIT 1", a).fetchone()  # le plus ancien encore ouvert
    if r:
        db.execute("UPDATE signals SET status='CLOSED' WHERE signal_id=?", (r["signal_id"],))
        db.commit()


def resolve_target(db, reply_to, T, ts):
    """Retrouve le signal d'origine. Jamais de BE 'global' : reponse directe, sinon actif unique."""
    if reply_to:
        r = db.execute("SELECT signal_id FROM signals WHERE msg_id=?", (reply_to,)).fetchone()
        if r:
            return r["signal_id"]
    sym = find_symbol(T)
    if sym:
        rows = db.execute("SELECT signal_id, side FROM signals WHERE symbol=? AND status NOT IN ('CLOSED','SKIPPED') AND ts>?",
                          (sym, ts - 48 * 3600)).fetchall()
        sd = find_side(T)
        if sd:
            rows = [r for r in rows if r["side"] == sd]
        if len(rows) == 1:
            return rows[0]["signal_id"]
        if len(rows) > 1:  # plusieurs ouverts : le plus recent
            return db.execute("SELECT signal_id FROM signals WHERE signal_id IN (%s) ORDER BY ts DESC LIMIT 1"
                              % ",".join("?" * len(rows)), [r["signal_id"] for r in rows]).fetchone()["signal_id"]
    return None


def entry_guard(db, out_dir, sig, ts):
    """Renvoie un texte (raison du refus) ou None si l'entree est autorisee. Applique aussi le coupe-circuit."""
    act = "status NOT IN ('CLOSED','SKIPPED','HIST')"   # HIST = historique relu au demarrage
    for r in db.execute(f"SELECT signal_id, entry FROM signals WHERE symbol=? AND side=? AND {act} AND ts>?",
                        (sig["symbol"], sig["side"], ts - CLUSTER_MIN * 60)):
        if r["entry"] and abs(sig["entry"] - r["entry"]) / r["entry"] * 100 <= CLUSTER_PCT:
            return f"rafale : meme setup deja suivi ({r['signal_id']})"
    n_sym = db.execute(f"SELECT COUNT(*) FROM signals WHERE symbol=? AND {act} AND ts>?",
                       (sig["symbol"], ts - 48 * 3600)).fetchone()[0]
    if n_sym >= MAX_OPEN_PER_SYMBOL:
        return f"limite {MAX_OPEN_PER_SYMBOL} signal(aux) actif(s) sur {sig['symbol']}"
    n_all = db.execute(f"SELECT COUNT(*) FROM signals WHERE {act} AND ts>?", (ts - 48 * 3600,)).fetchone()[0]
    if n_all >= MAX_OPEN_TOTAL:
        return f"limite {MAX_OPEN_TOTAL} signaux actifs au total"
    n_burst = db.execute("SELECT COUNT(*) FROM signals WHERE status!='SKIPPED' AND ts>?", (ts - BURST_SEC,)).fetchone()[0]
    if n_burst >= BURST_N:
        set_setting(db, "enabled", 0)
        emit(out_dir, {"id": fp("CTRL", "STOP", time.time_ns()), "kind": "CTRL", "action": "STOP",
                       "value": "", "ts": int(time.time())})
        log.error("COUPE-CIRCUIT : %s entrees en %ss => trading mis en PAUSE", n_burst, BURST_SEC)
        return f"COUPE-CIRCUIT : {n_burst} entrees en {BURST_SEC}s, trading mis en PAUSE (/start pour reprendre)"
    return None


def be_from_text(text):
    """Niveau de BE ecrit dans le signal du bot ("BE -> RR3") : renvoie 3.0, 0.0 si BE desactive, None si absent."""
    T = (text or "").upper()
    m = re.search(r"\bBE\b\s*(?:\u2192|->|=>|:|=)?\s*RR\s*(\d+(?:[.,]\d+)?)", T)
    if m:
        return to_f(m.group(1))
    if re.search(r"\bBE\b\s*(?:\u2192|->|=>|:|=)?\s*(?:OFF|NON|AUCUN|D[\u00c9E]SACTIV)", T):
        return 0.0
    return None


def bot_risk(text, setting):
    """Risque en $ : celui du signal du bot s'il y en a un (et si FOLLOW_BOT_RISK), sinon /risk ; plafonne par RISK_CAP."""
    r = signal_meta(text)["risk"] if FOLLOW_BOT_RISK else 0.0
    r = r if r > 0 else setting
    return min(r, RISK_CAP) if RISK_CAP > 0 and r > 0 else r


def open_fields(st, sid, sym, side, entry, sl, tp, lot, text, msg_id, ts, cid=None):
    return {"id": cid or sid, "kind": "OPEN", "signal_id": sid, "symbol": sym, "side": side, "entry": entry, "sl": sl,
            "tp": tp, "lot": lot, "risk_usd": bot_risk(text, st["risk"]),
            "be_rr": (lambda b: st["berr"] if b is None else b)(be_from_text(text)), "lock_usd": st["belock"],
            "sl_widen_pct": st["widen"], "max_retry": MAX_RETRY, "risk_tol": RISK_TOL, "msg_id": msg_id, "ts": int(ts)}


NOPRICE_RETRIES = int(os.environ.get("NOPRICE_RETRIES") or 3)   # "pas de cotation" : on redonne l'ordre a l'EA (il vient d'ajouter le symbole)
NOPRICE_DELAY = float(os.environ.get("NOPRICE_DELAY") or 6)
RETRY_Q = []      # [(heure, signal_id)]


def plan_retry(db, r, sid, now=None):
    """EA a repondu SKIPPED/NO_PRICE : programme un nouvel envoi (max NOPRICE_RETRIES, signal < 120 s). True = programme."""
    now = now or time.time()
    if r.get("reason") != "NO_PRICE" or not sid:
        return False
    row = db.execute("SELECT ts FROM signals WHERE signal_id=?", (sid,)).fetchone()
    n = db.execute("SELECT COUNT(*) FROM events WHERE signal_id=? AND kind='RETRY'", (sid,)).fetchone()[0]
    if not row or n >= NOPRICE_RETRIES or now - row["ts"] > 120:
        return False
    RETRY_Q.append((now + NOPRICE_DELAY, sid))
    return True


def run_retries(db, out_dir, now=None):
    now = now or time.time()
    due = [x for x in RETRY_Q if x[0] <= now]
    for x in due:
        RETRY_Q.remove(x)
        row = db.execute("SELECT * FROM signals WHERE signal_id=?", (x[1],)).fetchone()
        if not row or row["status"] in ("OPENED", "CLOSED"):
            continue
        n = db.execute("SELECT COUNT(*) FROM events WHERE signal_id=? AND kind='RETRY'", (x[1],)).fetchone()[0]
        eid = fp("RETRY", x[1], n)
        db.execute("INSERT INTO events VALUES(?,?,?,?,?)", (eid, x[1], "RETRY", row["msg_id"], now))
        db.execute("UPDATE signals SET status='RECEIVED' WHERE signal_id=?", (x[1],))
        db.commit()
        emit(out_dir, open_fields(get_settings(db), x[1], row["symbol"], row["side"], row["entry"], row["sl"], row["tp"],
                                  row["lot"], row["raw"], row["msg_id"], row["ts"], cid=eid))
        log.info("RELANCE %s/%s apres 'pas de cotation' (signal %s)", n + 1, NOPRICE_RETRIES, x[1])


def _handle_signal(db, out_dir, msg_id, reply_to, text, ts, sig):
    content = fp(sig["symbol"], sig["side"], sig["entry"], sig["sl"], sig["tp"])
    row = db.execute("SELECT signal_id, fingerprint, status FROM signals WHERE msg_id=?", (msg_id,)).fetchone()
    if row:
        if row["status"] == "SKIPPED":
            return None
        if row["fingerprint"] == content:
            log.info("DOUBLON ignore (meme message) msg=%s", msg_id)
            return None
        # message AlphaBot edite : on propage la nouvelle valeur SL/TP
        db.execute("UPDATE signals SET fingerprint=?, entry=?, sl=?, tp=?, raw=? WHERE signal_id=?",
                   (content, sig["entry"], sig["sl"], sig["tp"], text, row["signal_id"]))
        db.commit()
        eid = fp("MOD", row["signal_id"], sig["sl"], sig["tp"])
        try:
            db.execute("INSERT INTO events VALUES(?,?,?,?,?)", (eid, row["signal_id"], "MOD", msg_id, ts))
            db.commit()
        except sqlite3.IntegrityError:
            return None
        return emit(out_dir, {"id": eid, "kind": "MOD", "signal_id": row["signal_id"],
                              "symbol": sig["symbol"], "sl": sig["sl"], "tp": sig["tp"],
                              "msg_id": msg_id, "ts": int(ts)})
    dup = db.execute("SELECT signal_id FROM signals WHERE fingerprint=? AND ts>?",
                     (content, ts - DEDUP_WINDOW_H * 3600)).fetchone()
    if dup:
        log.info("DOUBLON ignore (meme contenu que %s) msg=%s", dup["signal_id"], msg_id)
        if DUP_NOTES:
          note_once(db, out_dir, msg_id, ts, "DUP",
                  f"Signal {sig['symbol']} {sig['side']} ignore (anti-doublon) | Meme contenu qu'un signal deja recu "
                  f"il y a moins de {DEDUP_WINDOW_H} h. Change l'entree, le SL ou le TP pour un nouveau test.")
        return None
    why = entry_guard(db, out_dir, sig, ts)
    if why:
        log.warning("ENTREE BLOQUEE (%s) msg=%s %s %s", why, msg_id, sig["side"], sig["symbol"])
        if DUP_NOTES or why.startswith("COUPE-CIRCUIT"):
            note_once(db, out_dir, msg_id, ts, "GUARD",
                      f"Signal {sig['symbol']} {sig['side']} NON envoye a l'EA | {why}")
        return None
    sid = fp(msg_id, content)
    st = get_settings(db)
    status = "RECEIVED" if st["enabled"] else "SKIPPED"
    db.execute("INSERT INTO signals VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
               (sid, msg_id, reply_to, sig["symbol"], sig["side"], content, sig["entry"],
                sig["sl"], sig["tp"], sig["lot"], status, ts, text))
    db.commit()
    if not st["enabled"]:
        log.info("PAUSE : signal %s %s memorise mais NON envoye (msg=%s)", sig["side"], sig["symbol"], msg_id)
        note_once(db, out_dir, msg_id, ts, "PAUSE",
                  f"Signal {sig['symbol']} {sig['side']} NON envoye a l'EA | Trading en PAUSE (/stop). Envoie /start pour reprendre.")
        return None
    cmd = emit(out_dir, open_fields(st, sid, sig["symbol"], sig["side"], sig["entry"], sig["sl"], sig["tp"], sig["lot"], text, msg_id, ts))
    if SIGNAL_CARDS:
        write_report(out_dir, {"kind": "SIGNAL", "src": "bot", "msg_id": msg_id, "signal_id": sid, "symbol": sig["symbol"], "side": sig["side"],
                               "digits": price_digits(sig["entry"], sig["sl"], sig["tp"]), "entry": sig["entry"],
                               "sl": sig["sl"], "tp": sig["tp"], "lot": sig["lot"], **signal_meta(text)})
    return cmd


def process(db, out_dir, msg_id, reply_to, text, ts):
    T = text.upper()
    if RE_RECAP.search(T):
        log.info("RECAP ignore msg=%s", msg_id)
        return None
    ev, n = result_event(T)
    if ev:                   # RR1/RR2/TP/SL/BE touche : carte image, jamais de commande pour l'EA
        try:
            bot_result_card(db, out_dir, msg_id, T, ts, ev, n)
        except Exception:
            log.exception("carte resultat msg=%s", msg_id)
        if ev != "RR_HIT":
            mark_closed(db, T, ts)
        return None
    if RE_RESULT.search(T):  # TP/SL/BE touche : trade termine, aucune commande
        mark_closed(db, T, ts)
        return None
    if RE_RR_OK.search(T):
        return None
    why = ""
    if reply_to and RE_MODIF.search(T):
        cmd = parse_mod(T)
        sig = None if cmd else parse_signal(T)
    else:
        sig, why = parse_signal_ex(T)
        cmd = None
    if sig:
        return _handle_signal(db, out_dir, msg_id, reply_to, text, ts, sig)
    if why and signal_like(T):     # ressemble a un signal mais pas compris : on le dit, jamais pris pour un BE
        log.warning("SIGNAL NON COMPRIS msg=%s : %s", msg_id, why)
        note_once(db, out_dir, msg_id, ts, "PARSE",
                  f"Message NON pris comme signal | Raison : {why} | Texte : {text[:140].replace(chr(10), ' / ')}")
        return None
    cmd = cmd or parse_be(T) or parse_mod(T) or parse_close(T)
    if not cmd:
        log.info("NON RECONNU msg=%s: %s", msg_id, text[:200].replace("\n", " | "))
        return None
    sid = resolve_target(db, reply_to, T, ts)
    if not sid:
        log.warning("%s ignore: signal d'origine introuvable ou ambigu (msg=%s)", cmd["kind"], msg_id)
        return None
    eid = fp(cmd["kind"], sid, cmd.get("price", 0), cmd.get("sl", 0), cmd.get("tp", 0))
    try:
        db.execute("INSERT INTO events VALUES(?,?,?,?,?)", (eid, sid, cmd["kind"], msg_id, ts))
        db.commit()
    except sqlite3.IntegrityError:
        log.info("%s deja transmis pour %s : ignore", cmd["kind"], sid)
        return None
    if cmd["kind"] == "CLOSE":
        db.execute("UPDATE signals SET status='CLOSED' WHERE signal_id=?", (sid,))
        db.commit()
    sym = db.execute("SELECT symbol FROM signals WHERE signal_id=?", (sid,)).fetchone()["symbol"]
    extra = {"lock_usd": get_settings(db)["belock"]} if cmd["kind"] == "BE" else {}
    return emit(out_dir, {"id": eid, "signal_id": sid, "symbol": sym, "msg_id": msg_id,
                          "ts": int(ts), **cmd, **extra})


# ============================== TELEGRAM ==============================
def rebuild_db(db, items, now=None, fresh_sec=None):
    """Demarrage a froid (base vide, ex. Render) : rejoue l'historique recent SANS rien envoyer a l'EA,
    pour que BE / MOD / CLOSE retrouvent leur signal et que les anciens messages ne soient pas re-executes.
    items = [(msg_id, reply_to, texte, timestamp)] du plus ancien au plus recent."""
    now = now or time.time()
    fresh_sec = FRESH_SEC if fresh_sec is None else fresh_sec
    sink = Path(tempfile.mkdtemp())
    n = 0
    for msg_id, reply_to, text, ts in items:
        if now - ts <= fresh_sec:
            continue
        try:
            process(db, sink, msg_id, reply_to, text, ts)
            n += 1
        except Exception:
            log.exception("rebuild msg=%s", msg_id)
    # les anciens signaux ne doivent pas remplir les limites (BE / CLOSE les retrouvent quand meme)
    db.execute("UPDATE signals SET status='HIST' WHERE status='RECEIVED' AND ts<=?", (now - fresh_sec,))
    db.commit()
    shutil.rmtree(sink, ignore_errors=True)
    return n


RESTORABLE = ("/stop", "/start", "/risk", "/auto", "/be", "/berr", "/widen")


def restore_settings(db, texts):
    """Rejoue tes anciennes commandes (Messages enregistres) pour retrouver pause / risque / BE+ / widen."""
    sink = Path(tempfile.mkdtemp())
    n = 0
    for t in texts:
        w = t.split()
        if w and w[0].lower().split("@")[0] in RESTORABLE:
            handle_control(db, sink, t)
            n += 1
    shutil.rmtree(sink, ignore_errors=True)
    return n


async def restore_state(client, db):
    if db.execute("SELECT COUNT(*) FROM signals").fetchone()[0] == 0:
        msgs = [m async for m in client.iter_messages(GROUP, limit=REBUILD_N)]
        items = [(m.id, m.reply_to_msg_id, m.raw_text, m.date.timestamp()) for m in reversed(msgs)
                 if (m.raw_text or "").strip()]
        log.info("Base vide : %s messages rejoues pour reconstruire l'etat", rebuild_db(db, items))
    if db.execute("SELECT COUNT(*) FROM settings").fetchone()[0] == 0:
        msgs = [m async for m in client.iter_messages("me", limit=300)]
        texts = [m.raw_text for m in reversed(msgs) if (m.raw_text or "").startswith("/")]
        log.info("Reglages : %s commandes rejouees", restore_settings(db, texts))


def setup_logging():
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fh = RotatingFileHandler("gateway.log", maxBytes=2_000_000, backupCount=5, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    logging.basicConfig(level=logging.INFO, handlers=[fh, sh])


async def forward_events(client):
    path = OUT_DIR / "events.log"
    pos = path.stat().st_size if path.exists() else 0
    while True:
        await asyncio.sleep(5)
        try:
            if not path.exists():
                continue
            size = path.stat().st_size
            if size < pos:
                pos = 0
            if size > pos:
                with open(path, "rb") as f:
                    f.seek(pos)
                    data = f.read().decode("cp1252", errors="replace")
                    pos = f.tell()
                await client.send_message(REPORT_GROUP, "EA MT5 :\n" + data[-3500:])
        except Exception as e:
            log.warning("forward_events: %s", e)


# ============================== PILOTAGE (commandes dans le groupe de rapports) ==============================
PILOT_HELP = ("Pilotage :\n/status : tout l'etat (EA, compte, positions, signaux)\n/positions : positions reelles sur MT5\n"
              "/signals : derniers signaux recus et ce qu'ils sont devenus\n/account : compte MT5\n/ping : teste l'EA\n"
              "/stop /start /risk 50 /auto /be 1 /berr 2 /widen 10 : reglages")
STATUS_FR = {"RECEIVED": "envoye a l'EA (en attente)", "OPENED": "OUVERT sur MT5", "SKIPPED": "non pris",
             "CLOSED": "termine"}


def _ago(sec):
    sec = int(max(0, sec))
    return f"{sec}s" if sec < 90 else (f"{sec // 60} min" if sec < 5400 else f"{sec / 3600:.1f} h")


def pilot_text(db, out_dir, cmd, now=None):
    """Reponse texte a /status /positions /signals (None = pas une commande de pilotage)."""
    now = now or time.time()
    acc = read_account(out_dir)
    if cmd == "/positions":
        if not acc:
            return "Aucune donnee du compte (EA pas lance ?)."
        return format_account(acc, now)
    if cmd == "/signals":
        rows = db.execute("SELECT * FROM signals ORDER BY ts DESC LIMIT 10").fetchall()
        if not rows:
            return "Aucun signal suivi."
        out = ["Derniers signaux (du plus recent) :"]
        for r in rows:
            out.append(f"- {r['symbol']} {r['side']} | entree {r['entry']:g} SL {r['sl']:g} TP {r['tp']:g}\n"
                       f"  {STATUS_FR.get(r['status'], r['status'])} | il y a {_ago(now - r['ts'])}")
        return "\n".join(out)
    if cmd == "/status":
        st = get_settings(db)
        cnt = {k: db.execute("SELECT COUNT(*) FROM signals WHERE status=? AND ts>?", (k, now - 48 * 3600)).fetchone()[0]
               for k in ("RECEIVED", "OPENED")}
        pend = len(list(Path(out_dir).glob("cmd_*.txt"))) if Path(out_dir).exists() else 0
        lp = STATE.get("last_poll")
        out = [describe(st), "",
               f"EA : {'joignable, derniere lecture il y a ' + _ago(now - lp) if lp else 'jamais vue depuis le demarrage'}",
               f"Commandes en attente de lecture par l'EA : {pend}",
               f"Signaux (48 h) : {cnt['OPENED']} ouvert(s) sur MT5, {cnt['RECEIVED']} envoye(s) en attente", ""]
        out.append(format_account(acc, now) if acc else "Compte : aucune donnee.")
        return "\n".join(out)
    return None


async def send_account(client):
    d = read_account(OUT_DIR)
    txt = format_account(d) if d else "Compte : aucune donnee (EA pas lance ou account.txt absent)."
    await client.send_message(REPORT_GROUP, txt)


async def report_account(client):
    try:
        await client.send_message(REPORT_GROUP, "Passerelle AlphaBot demarree.")
    except Exception as e:
        log.warning("message de demarrage: %s", e)
    await asyncio.sleep(20)
    while True:
        try:
            await send_account(client)
        except Exception as e:
            log.warning("report_account: %s", e)
        await asyncio.sleep(ACCOUNT_REPORT_MIN * 60)


async def main():
    from telethon import TelegramClient, events
    from telethon.sessions import StringSession
    sess = os.environ.get("TG_SESSION")
    client = TelegramClient(StringSession(sess) if sess else SESSION, API_ID, API_HASH,
                            connection_retries=-1, retry_delay=5, auto_reconnect=True)
    db = open_db(DB_PATH)
    seen = {}  # msg_id -> texte deja traite

    async def handle(m):
        text = m.raw_text or ""
        if not text.strip() or seen.get(m.id) == text:
            return
        if getattr(m, "photo", None):
            BOT_MEDIA[m.id] = m.photo
            while len(BOT_MEDIA) > 300:
                BOT_MEDIA.pop(next(iter(BOT_MEDIA)))
        try:
            process(db, OUT_DIR, m.id, m.reply_to_msg_id, text, m.date.timestamp())
            seen[m.id] = text
        except Exception:
            log.exception("Erreur de traitement msg=%s", m.id)

    @client.on(events.NewMessage(chats=GROUP))
    async def _new(e):
        await handle(e.message)

    @client.on(events.MessageEdited(chats=GROUP))
    async def _edit(e):
        await handle(e.message)

    @client.on(events.NewMessage(chats=REPORT_GROUP, outgoing=True))   # tes commandes tapees dans le groupe de rapports
    async def _pilot(e):
        t = (e.raw_text or "").strip()
        if not t.startswith("/"):
            return
        c = t.split()[0].lower().split("@")[0]
        try:
            if c == "/account":
                await send_account(client)
                return
            r = pilot_text(db, OUT_DIR, c)
            if r is None and c in ("/help", "/aide"):
                r = PILOT_HELP
            if r is None:
                r = handle_control(db, OUT_DIR, t)
            if r:
                await client.send_message(REPORT_GROUP, r)
        except Exception:
            log.exception("Erreur commande groupe %s", t)

    @client.on(events.NewMessage(chats="me"))  # tes commandes : "Messages enregistres"
    async def _ctl(e):
        t = (e.raw_text or "").strip()
        if not t.startswith("/"):
            return
        try:
            if t.split()[0].lower().split("@")[0] == "/account":
                await send_account(client)
                return
            r = pilot_text(db, OUT_DIR, t.split()[0].lower().split("@")[0]) or handle_control(db, OUT_DIR, t)
            if r:
                await client.send_message("me", r)
        except Exception:
            log.exception("Erreur commande %s", t)

    if sess:                                   # cloud (Render) : jamais de saisie interactive
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError("TG_SESSION invalide ou expiree : regenere-la avec make_session.py")
    else:
        await client.start()
    await client.get_dialogs()
    try:
        await client.catch_up()
    except Exception as e:
        log.warning("catch_up: %s", e)
    await restore_state(client, db)
    log.info("Passerelle active. Groupe=%s  Sortie=%s", GROUP, OUT_DIR)

    async def poll():
        while True:
            try:
                msgs = [m async for m in client.iter_messages(GROUP, limit=BACKLOG)]
                for m in reversed(msgs):
                    await handle(m)
            except Exception as e:
                log.warning("poll: %s", e)
            await asyncio.sleep(POLL_SEC)

    tasks = [asyncio.create_task(poll()), asyncio.create_task(report_account(client)),
             asyncio.create_task(forward_reports(client, db)), asyncio.create_task(watch_unconsumed(client))]
    if FORWARD_EA_EVENTS:
        tasks.append(asyncio.create_task(forward_events(client)))
    await client.run_until_disconnected()
    for t in tasks:
        t.cancel()


# ============================== TESTS ==============================
def selftest():
    tmp = Path(tempfile.mkdtemp())
    dbp, out = tmp / "t.db", tmp / "out"
    db = open_db(dbp)
    t0 = time.time()
    n = lambda: len(list(out.glob("cmd_*.txt"))) if out.exists() else 0
    res = []

    def check(name, cond):
        res.append(cond)
        print(("PASS  " if cond else "FAIL  ") + name)

    # NB : formats de messages SUPPOSES (a remplacer par de vrais messages AlphaBot)
    BUY = "BUY XAUUSD\nEntree: 4700.50\nSL: 4695.00\nTP1: 4712.00\nTP2: 4720.00\nLot: 0.05\nRisque: 5$"
    SELL = "SELL BTCUSD\nEntree: 95000\nSL: 95500\nTP: 94000\nLot: 0.02"
    BUY2 = "BUY XAUUSD\nEntree: 4710.00\nSL: 4705.00\nTP: 4725.00\nLot: 0.05"

    c = process(db, out, 100, None, BUY, t0)
    check("1. Signal BUY normal", c and c["kind"] == "OPEN" and c["side"] == "BUY" and c["tp"] == 4712.0)
    c = process(db, out, 101, None, SELL, t0 + 5)
    check("2. Signal SELL normal", c and c["side"] == "SELL" and c["symbol"] == "BTCUSD")
    before = n()
    process(db, out, 102, None, BUY, t0 + 10)
    check("3. Meme signal recu deux fois -> ignore", n() == before)
    db.close()
    db = open_db(dbp)  # "redemarrage"
    process(db, out, 100, None, BUY, t0)
    process(db, out, 103, None, BUY, t0 + 20)
    check("4. Meme signal apres redemarrage -> ignore", n() == before)
    c = process(db, out, 104, None, BUY2, t0 + 30)
    check("5. Deux signaux differents sur le meme actif -> acceptes", c and c["kind"] == "OPEN")
    c = process(db, out, 105, 100, "BE", t0 + 40)
    check("6. BE sur reponse au signal -> cible correcte", c and c["kind"] == "BE" and c["signal_id"] == fp(100, fp("XAUUSD", "BUY", 4700.5, 4695.0, 4712.0)))
    before = n()
    process(db, out, 106, 100, "BE", t0 + 50)
    check("7. BE recu deux fois -> ignore", n() == before)
    c = process(db, out, 107, 100, "Modification SL: 4698.00", t0 + 60)
    check("9. Modification de SL -> commande MOD", c and c["kind"] == "MOD" and c["sl"] == 4698.0)
    before = n()
    c = process(db, out, 108, None, "BE", t0 + 70)
    check("+  BE sans reponse ni actif unique -> ignore (jamais de BE global)", n() == before and c is None)
    c = process(db, out, 109, 101, "BE 94900.5", t0 + 80)
    check("+  BE avec prix explicite", c and c["price"] == 94900.5)
    # --- vrais formats du bot (17/12/2026) ---
    REAL = "\U0001F7E2 AUS200 M1 \u2014 QML ACHAT \u00b7 r\u00e9action PIN BAR\n\U0001F4CD Entr\u00e9e 8 740.50\n\U0001F6E1 SL 8 737.65\n\U0001F3AF TP1 8 749.04 (RR fixe) \u00b7 RR 3.00\n\U0001F3AF TP2 \u2014\n\U0001F512 BE \u2192 RR2\n\U0001F4B0 Lot 33.5 \u00b7 risque 61.00 $"
    c = process(db, out, 900, None, REAL, t0 + 200)
    check("R1. Format reel du bot AUS200 -> OPEN", c and c["kind"] == "OPEN" and c["symbol"] == "AUS200" and c["side"] == "BUY" and c["sl"] == 8737.65 and c["tp"] == 8749.04 and c["lot"] == 33.5)
    c = process(db, out, 901, None, REAL.replace("AUS200", "AUS200m").replace("8 740.50", "8 741.50"), t0 + 210)
    check("R2. Suffixe broker AUS200m accepte", c and c["symbol"] == "AUS200")
    MKT = "\U0001F534 XAUUSD M5 \u2014 VENTE MARCH\u00c9 (direct)\n\U0001F4CD Entr\u00e9e 3 624.90\n\U0001F6E1 SL 3 629.90\n\U0001F3AF TP1 3 609.90\n\U0001F512 BE \u2192 RR2\n\U0001F4B0 Lot 0.01"
    c = process(db, out, 902, None, MKT, t0 + 220)
    check("R3. Message test MARCHE direct (sans risque) -> OPEN", c and c["kind"] == "OPEN" and c["side"] == "SELL" and c["lot"] == 0.01)
    # --- cartes resultat depuis les messages du bot ---
    rep_dir = out / "reports"
    nrep = lambda: len(list(rep_dir.glob("rep_gw_*.txt"))) if rep_dir.exists() else 0
    SIGA = "\U0001F7E2 AUS200 M1 \u2014 QML ACHAT \u00b7 r\u00e9action PIN BAR\n\U0001F4CD Entr\u00e9e 8 735.20\n\U0001F6E1 SL 8 730.79\n\U0001F3AF TP1 8 748.44 (RR fixe) \u00b7 RR 3.00\n\U0001F3AF TP2 \u2014\n\U0001F512 BE \u2192 RR2\n\U0001F4B0 Lot 21.58 \u00b7 risque 60.98 $"
    process(db, out, 950, None, SIGA, t0 + 300)
    cmdf = sorted(out.glob("cmd_*.txt"))
    check("B1. BE -> RR2 du signal du bot lu et transmis a l'EA", any("be_rr=2.0" in f.read_text() for f in cmdf))
    c3 = process(db, out, 7001, None, SIGA.replace("AUS200", "GBPJPY").replace("8 735.20", "8 636.20").replace("8 730.79", "8 631.79").replace("8 748.44", "8 649.44").replace("BE \u2192 RR2", "BE \u2192 RR3"), t0 + 299)
    check("B2. le bot passe a BE -> RR3 : l'EA recoit be_rr=3", c3 and c3.get("be_rr") == 3.0)
    b0, c0 = nrep(), n()
    process(db, out, 949, None, "\U0001F7E1 RR1 \u2705 \u2014 AUS200 BUY", t0 + 301)
    check("S1. signal non ouvert sur MT5 -> AUCUNE carte resultat", nrep() == b0)
    sync_status(db, {"kind": "OPENED", "symbol": "AUS200m", "side": "BUY"})   # l'EA confirme l'ouverture
    c = process(db, out, 951, None, "\U0001F7E1 RR1 \u2705 \u2014 AUS200 BUY", t0 + 310)
    check("K1. RR1 du bot -> carte, aucune commande EA", c is None and nrep() == b0 + 1 and n() == c0)
    process(db, out, 951, None, "\U0001F7E1 RR1 \u2705 \u2014 AUS200 BUY", t0 + 310)
    check("K2. meme message RR1 relu (redemarrage) -> pas de 2e carte", nrep() == b0 + 1)
    process(db, out, 953, None, "\U0001F7E1 RR2 \u2705 \u2014 AUS200 BUY", t0 + 320)
    process(db, out, 954, None, "\U0001F3AF TP \u2705 \u2014 AUS200 BUY (+3.0R)", t0 + 330)
    check("K3. RR2 puis TP -> 3 cartes en tout", nrep() == b0 + 3)
    last = sorted(rep_dir.glob("rep_gw_*.txt"))[-1]
    rr = read_kv(last)
    check("K4. carte TP : kind, resultat +3.0R, tf M1", rr["kind"] == "TP_HIT" and float(rr["result_r"]) == 3.0 and rr["tf"] == "M1" and rr["symbol"] == "AUS200")
    check("K5. rendu image OK", render_trade_card(rr, tmp / "k.png") and (tmp / "k.png").stat().st_size > 5000)
    b1 = nrep()
    process(db, out, 955, None, "\U0001F534 SL \u274c \u2014 GBPUSD SELL (-1.0R)", t0 + 340)
    check("K6. resultat d'un signal inconnu -> rien", nrep() == b1)
    # --- symboles quelconques, TP1/TP2, explications ---
    def mk(sym, side, e, sl, tp, head="QML", tps="TP1"):
        em = "\U0001F7E2" if side == "ACHAT" else "\U0001F534"
        return f"{em} {sym} M5 \u2014 {head} {side} \u00b7 r\u00e9action PIN BAR\n\U0001F4CD Entr\u00e9e {e}\n\U0001F6E1 SL {sl}\n\U0001F3AF {tps} {tp} (RR fixe) \u00b7 RR 3.00\n\U0001F3AF TP2 \u2014\n\U0001F512 BE \u2192 RR2\n\U0001F4B0 Lot 1.5 \u00b7 risque 60 $"
    c = process(db, out, 1000, None, mk("US30", "ACHAT", "44 100.5", "44 080.5", "44 160.5"), t0 + 400)
    check("G1. US30 ACHAT QML -> OPEN", c and c["symbol"] == "US30" and c["side"] == "BUY" and c["tp"] == 44160.5)
    c = process(db, out, 1001, None, mk("ABCD100", "VENTE", "2 000.50", "2 010.50", "1 970.50"), t0 + 410)
    check("G2. symbole inconnu ABCD100 -> OPEN", c and c["symbol"] == "ABCD100" and c["side"] == "SELL")
    c = process(db, out, 1002, None, mk("XAUUSDm", "VENTE", "3 650.10", "3 655.10", "3 635.10"), t0 + 420)
    check("G3. XAUUSDm (suffixe m) -> XAUUSD", c and c["symbol"] == "XAUUSD")
    c = process(db, out, 1003, None, mk("EURUSD", "ACHAT", "1.10000", "1.09900", "1.10300").replace("TP1 1.10300 (RR fixe)", "TP1 \u2014").replace("TP2 \u2014", "TP2 1.10300"), t0 + 430)
    check("G4. TP1 vide, TP2 renseigne -> TP2 pris", c and c["tp"] == 1.103)
    c = process(db, out, 1004, None, "\U0001F7E2 GBPUSD \u2014 ACHAT\nEntr\u00e9e 1.30000\nSL 1.29900\nTP 1.30300", t0 + 440)
    check("G5. ACHAT seul (sans QML) -> OPEN", c and c["symbol"] == "GBPUSD" and c["side"] == "BUY")
    c = process(db, out, 1005, None, "BUY AUDUSD\nEntry: 0.65000\nSL: 0.64900\nTP1: 0.65300\nTP2: 0.65600", t0 + 450)
    check("G6. format anglais BUY + TP1/TP2 -> OPEN", c and c["symbol"] == "AUDUSD" and c["tp"] == 0.653)
    before = n()
    c = process(db, out, 1006, 1004, "\U0001F512 BE arm\u00e9 \u2014 GBPUSD BUY \u00b7 SL \u2192 entr\u00e9e", t0 + 460)
    check("G7. message BE arme -> commande BE, pas pris pour un signal", c and c["kind"] == "BE")
    nrep2 = lambda k: len([f for f in (rep_dir.glob("rep_gw_*.txt") if rep_dir.exists() else []) if f"kind={k}" in f.read_text(encoding="cp1252")])
    check("S1. carte SIGNAL creee a la reception", nrep2("SIGNAL") >= 5)
    nn = nrep2("GW_NOTE")
    c = process(db, out, 1010, None, "\U0001F7E2 EURUSD M1 \u2014 QML ACHAT\n\U0001F4CD Entr\u00e9e \u2014\n\U0001F6E1 SL 1.0900\n\U0001F3AF TP1 1.1100", t0 + 470)
    check("N1. entree illisible -> explication, aucune commande", c is None and nrep2("GW_NOTE") == nn + 1)
    process(db, out, 1010, None, "\U0001F7E2 EURUSD M1 \u2014 QML ACHAT\n\U0001F4CD Entr\u00e9e \u2014\n\U0001F6E1 SL 1.0900\n\U0001F3AF TP1 1.1100", t0 + 471)
    check("N2. meme message relu -> explication pas repetee", nrep2("GW_NOTE") == nn + 1)
    c = process(db, out, 1011, None, mk("EURUSD", "ACHAT", "1.10000", "1.10100", "1.10300"), t0 + 480)
    check("N3. SL du mauvais cote -> explication", c is None and nrep2("GW_NOTE") == nn + 2)
    process(db, out, 1012, None, mk("EURUSD", "ACHAT", "1.20000", "1.19900", "1.20300"), t0 + 490)
    process(db, out, 1013, None, mk("EURUSD", "ACHAT", "1.20000", "1.19900", "1.20300"), t0 + 491)
    check("N4. doublon (autre message) -> explication", nrep2("GW_NOTE") == nn + 3)
    handle_control(db, out, "/stop")
    c = process(db, out, 1014, None, mk("EURUSD", "VENTE", "1.30000", "1.30100", "1.29700"), t0 + 500)
    check("N5. pause -> explication, rien envoye", c is None and nrep2("GW_NOTE") == nn + 4)
    handle_control(db, out, "/start")
    process(db, out, 1020, None, "\U0001F7E1 RR1 \u2705 \u2014 ABCD100 SELL", t0 + 510)
    check("N6. resultat sur symbole inconnu -> carte", nrep2("RR_HIT") >= 2)
    rr = [read_kv(f) for f in sorted(rep_dir.glob("rep_gw_*.txt"))]
    sg = [x for x in rr if x["kind"] == "SIGNAL"][-1]
    check("N7. rendu image d'un signal", render_trade_card(sg, tmp / "sg.png") and (tmp / "sg.png").stat().st_size > 5000)
    nt = [x for x in rr if x["kind"] == "GW_NOTE" and "Raison" in x.get("note", "")][0]
    check("N8. texte de l'explication lisible", "Raison" in format_report(nt) and "\n" in format_report(nt))
    # --- commandes Telegram ---
    handle_control(db, out, "/stop")
    before = n()
    c = process(db, out, 200, None, "BUY EURUSD\nEntree: 1.1000\nSL: 1.0950\nTP: 1.1100", t0 + 100)
    check("C1. /stop : signal non envoye", c is None and n() == before)
    handle_control(db, out, "/start")
    before = n()
    process(db, out, 201, None, "BUY EURUSD\nEntree: 1.1000\nSL: 1.0950\nTP: 1.1100", t0 + 110)
    check("C2. /start : signal saute pendant la pause n'entre pas apres coup", n() == before)
    c = process(db, out, 202, None, "BUY GBPUSD\nEntree: 1.2700\nSL: 1.2650\nTP: 1.2800", t0 + 120)
    check("C3. /start : nouveau signal accepte", c and c["kind"] == "OPEN")
    handle_control(db, out, "/risk 50")
    c = process(db, out, 203, None, "SELL GBPUSD\nEntree: 1.2700\nSL: 1.2750\nTP: 1.2600", t0 + 130)
    check("C4. /risk 50 transmis a l'EA en $", c and c["risk_usd"] == 50.0 and c["sl_widen_pct"] == DEFAULT_WIDEN)
    handle_control(db, out, "/auto")
    c = process(db, out, 204, None, "BUY USDJPY\nEntree: 150.00\nSL: 149.50\nTP: 151.00", t0 + 140)
    check("C5. /auto : plus de risque impose", c and c["risk_usd"] == 0.0)
    check("C6. montant negatif refuse", "Usage" in handle_control(db, out, "/risk -5"))
    handle_control(db, out, "/risk 1000")
    check("C7. /risk 1000 accepte", "1000 $" in handle_control(db, out, "/status"))
    (out).mkdir(parents=True, exist_ok=True)
    (out / "account.txt").write_text(
        f"ts={int(time.time())}\nlogin=123456\nserver=Exness-Real\ncurrency=USD\nbalance=10250.5\n"
        "equity=10300.25\nprofit=49.75\nmargin_free=9800\nmargin_level=2100\npositions=1\n"
        "pos=XAUUSD,BUY,0.05,49.75\n", encoding="ascii")
    txt = format_account(read_account(out))
    check("A1. rapport compte", "10,250.50 USD" in txt and "XAUUSD BUY 0.05" in txt and "ATTENTION" not in txt)
    old = format_account(read_account(out), now=time.time() + 900)
    check("A2. alerte si donnees perimees", "ATTENTION" in old)
    rp = {"kind": "OPENED", "symbol": "XAUUSDm", "side": "BUY", "digits": "2", "signal_entry": "4700.50",
          "fill": "4700.72", "sl": "4694.90", "tp": "4712.00", "sl_signal": "4695.00", "tp_signal": "4712.00",
          "lot": "0.09", "risk": "52.38", "risk_target": "50.00", "spread": "0.22", "rr": "1.94",
          "attempts": "2", "widen_pct": "5.0", "verified": "1"}
    t = format_report(rp)
    check("R1. rapport OPENED", "ACHAT" in t and "4700.72" in t and "52.38" in t and "élargi" in t and "vérifiés" in t)
    png = tmp / "card.png"
    ok = render_card(rp, png)
    check("R2. image (ou Pillow absent)", (ok and png.exists() and png.stat().st_size > 5000) or not ok)
    be = format_report({"kind": "BE_OK", "symbol": "XAUUSDm", "side": "BUY", "digits": "2",
                        "old_sl": "4694.90", "new_sl": "4700.72", "open": "4700.72"})
    check("R3. rapport BE+", "BE+ appliqué" in be and "4700.72" in be and "2 fois" in be)
    sk = format_report({"kind": "SKIPPED", "reason": "SPREAD", "symbol": "EURUSDm", "side": "SELL", "spread": "0.00040", "digits": "5"})
    check("R4. rapport signal annule", "NON pris" in sk and "Spread" in sk)
    (out / "reports").mkdir(exist_ok=True)
    (out / "reports" / "rep_x.txt").write_text("kind=BE_FAILED\nsymbol=XAUUSD\nnote=test\n", encoding="cp1252")
    check("R5. lecture fichier rapport", "non appliqué" in format_report(read_kv(out / "reports" / "rep_x.txt")))
    c = process(db, out, 300, None, "BUY AUDUSD\nEntree: 0.6600\nSL: 0.6550\nTP: 0.6700", t0 + 200)
    check("R6. tolerance de risque transmise a l'EA", c and c["risk_tol"] == RISK_TOL)
    handle_control(db, out, "/be 1.5")
    process(db, out, 400, None, "BUY EURGBP\nEntree: 0.8500\nSL: 0.8450\nTP: 0.8600", t0 + 300)
    c = process(db, out, 401, 400, "BE", t0 + 310)
    check("B1. BE transmis avec le profit minimum", c and c["kind"] == "BE" and c["lock_usd"] == 1.5)
    check("B2. /be negatif refuse", "Usage" in handle_control(db, out, "/be -1"))
    fb = format_report({"kind": "BE_FALLBACK", "symbol": "EURGBPm", "side": "BUY", "digits": "5", "be_target": "0.85012", "new_sl": "0.84990"})
    check("B3. message repli", "plus proche" in fb and "automatiquement" in fb)
    # --- demarrage a froid (base vide) ---
    db2 = open_db(tmp / "cold.db")
    now = time.time()
    S1 = "BUY NZDUSD\nEntree: 0.6000\nSL: 0.5950\nTP: 0.6100"
    items = [(500, None, S1, now - 1000), (501, 500, "BE", now - 900),
             (502, None, "SELL CADJPY\nEntree: 110.00\nSL: 110.50\nTP: 109.00", now - 20)]
    cold_out = tmp / "cold_out"
    n_rb = rebuild_db(db2, items, now=now)
    check("F1. rebuild : rien envoye a l'EA", n_rb == 2 and not cold_out.exists())
    check("F2. rebuild : le message tout frais est laisse au traitement normal",
          db2.execute("SELECT COUNT(*) FROM signals WHERE msg_id=502").fetchone()[0] == 0)
    c = process(db2, cold_out, 500, None, S1, now - 1000)
    c2 = process(db2, cold_out, 501, 500, "BE", now - 900)
    check("F3. anciens messages relus apres redemarrage -> ignores", c is None and c2 is None)
    c = process(db2, cold_out, 502, None, items[2][2], now - 20)
    check("F4. signal frais -> envoye", c and c["kind"] == "OPEN")
    c = process(db2, cold_out, 503, 502, "BE", now)
    check("F5. BE d'un signal vu pendant le rebuild ou apres -> trouve", c and c["kind"] == "BE")
    db3 = open_db(tmp / "cold2.db")
    restore_settings(db3, ["/stop", "/risk 80", "/be 2", "/status", "bonjour", "/widen 5"])
    s = get_settings(db3)
    check("F6. reglages restaures depuis Telegram", (not s["enabled"]) and s["risk"] == 80 and s["belock"] == 2 and s["widen"] == 5)
    pg = format_report({"kind": "CTRL", "action": "PING", "ready": "1", "note": ""})
    check("P1. ping EA pret", "joignable" in pg and "Prêt à trader" in pg)
    pg = format_report({"kind": "CTRL", "action": "PING", "ready": "0", "note": "Algo Trading desactive dans MT5"})
    check("P2. ping EA bloque", "BLOQUÉ" in pg and "Algo Trading" in pg)
    nr = format_report({"kind": "SKIPPED", "reason": "NOT_READY", "note": "MT5 non connecte au serveur du broker", "symbol": "XAUUSD", "side": "BUY"})
    check("P3. refus NOT_READY detaille", "bloqué" in nr and "non connecte" in nr)
    before = n()
    rp_ = handle_control(db, out, "/ping")
    check("P4. /ping envoie une commande CTRL", "Ping" in rp_ and n() == before + 1)
    handle_control(db, out, "/berr 2.5")
    c = process(db, out, 600, None, "BUY EURCHF\nEntree: 0.9500\nSL: 0.9450\nTP: 0.9600", t0 + 400)
    check("E1. OPEN transmet le BE auto (RR) et le profit minimum", c and c["be_rr"] == 2.5 and c["lock_usd"] == 1.5)
    handle_control(db, out, "/berr 0")
    c = process(db, out, 601, None, "BUY NZDCAD\nEntree: 0.8200\nSL: 0.8150\nTP: 0.8300", t0 + 410)
    check("E2. /berr 0 desactive le BE auto", c and c["be_rr"] == 0.0)
    check("E3. /berr hors limites refuse", "Usage" in handle_control(db, out, "/berr -1"))
    check("E4. /status mentionne le BE auto", "BE auto" in handle_control(db, out, "/status"))
    o = format_report({"kind": "OPENED", "symbol": "XAUUSDm", "side": "BUY", "digits": "2", "fill": "4700.7", "sl": "4695", "tp": "4712",
                       "be_rr": "2.0", "be_trigger": "4712.10", "verified": "1"})
    check("E5. rapport OPENED indique le BE auto", "RR2" in o and "4712.10" in o)
    tr = format_report({"kind": "BE_TRIGGER", "symbol": "XAUUSDm", "side": "BUY", "digits": "2", "rr": "2.0", "price": "4712.15"})
    check("E6. rapport declenchement RR", "RR2.0 atteint" in tr and "sans attendre" in tr)
    ba = format_report({"kind": "BE_OK", "auto": "1", "symbol": "XAUUSDm", "side": "BUY", "digits": "2", "old_sl": "4695", "new_sl": "4702", "open": "4700.7"})
    check("E7. BE_OK automatique", "BE automatique" in ba and "BE+ appliqué" in ba)
    print("\nTests 8 (BE sur position cloturee) et 10 (coupure/reconnexion) : a faire sur Exness Demo.")
    print("RESULTAT:", "TOUT OK" if all(res) else "ECHEC")
    return all(res)



# ============================== SERVEUR HTTP (EA <-> Render) ==============================
import html
import hmac
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

EA_TOKEN = os.environ.get("EA_TOKEN", "")
NAME_RE = re.compile(r"^cmd_[A-Za-z0-9_.-]+\.txt$")
MAX_POLL = 20
STATE = {"last_poll": 0.0}
LOOP = None
LOGIN = {"client": None, "phone": "", "hash": "", "stage": "phone", "session": "", "error": ""}


# --- connexion Telegram depuis un navigateur (pas d'ordinateur necessaire) ---
async def login_prepare():
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    c = TelegramClient(StringSession(), API_ID, API_HASH)
    await c.connect()
    LOGIN["client"] = c


async def login_send_code(phone):
    r = await LOGIN["client"].send_code_request(phone)
    LOGIN.update(phone=phone, hash=r.phone_code_hash, stage="code")


async def login_sign_in(code, password):
    from telethon.errors import SessionPasswordNeededError
    c = LOGIN["client"]
    try:
        if LOGIN["stage"] == "password":
            await c.sign_in(password=password)
        else:
            await c.sign_in(phone=LOGIN["phone"], code=code, phone_code_hash=LOGIN["hash"])
    except SessionPasswordNeededError:
        LOGIN["stage"] = "password"
        return
    LOGIN["session"] = c.session.save()
    LOGIN["stage"] = "done"


def login_page(key):
    st, err, e = LOGIN["stage"], LOGIN["error"], html.escape
    k = e(key, quote=True)
    css = ("<style>body{font-family:sans-serif;max-width:430px;margin:20px auto;padding:0 14px;background:#0f172a;color:#f8fafc}"
           "input,button,textarea{width:100%;box-sizing:border-box;font-size:18px;padding:12px;margin:8px 0;border-radius:8px;border:0}"
           "button{background:#22c55e;font-weight:bold}.e{color:#fca5a5}textarea{height:200px;font-size:13px}a{color:#93c5fd}</style>")
    out = ("<meta name=viewport content='width=device-width,initial-scale=1'>" + css +
           "<h2>AlphaBot - connexion Telegram</h2>")
    if err:
        out += f"<p class=e>{e(err)}</p>"
    hid = f"<input type=hidden name=key value='{k}'>"
    if st == "phone":
        out += (f"<form method=post>{hid}<p>Ton numéro Telegram (format international)</p>"
                "<input name=phone type=tel placeholder='+33612345678' required><button>Recevoir le code</button></form>")
    elif st == "code":
        out += (f"<form method=post>{hid}<p>Code reçu dans l'appli Telegram (message de « Telegram »)</p>"
                "<input name=code inputmode=numeric autocomplete=off required><button>Valider</button></form>"
                f"<form method=post>{hid}<input type=hidden name=reset value=1><button style='background:#475569'>Recommencer</button></form>")
    elif st == "password":
        out += (f"<form method=post>{hid}<p>Mot de passe de vérification en deux étapes</p>"
                "<input name=password type=password required><button>Valider</button></form>")
    else:
        out += ("<p>Connecté ✅ Copie cette valeur dans Render : Environment → <b>TG_SESSION</b>, "
                "puis redéploie. Ne la partage jamais.</p>"
                f"<textarea readonly onclick='this.select()'>{e(LOGIN['session'])}</textarea>")
    return out


def _run(coro):
    return asyncio.run_coroutine_threadsafe(coro, LOOP).result(timeout=60)


def _atomic_write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body=b"", head=False, ctype="text/plain"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not head:
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass  # navigateur ferme avant la fin

    def _key_ok(self, key):
        return bool(EA_TOKEN) and hmac.compare_digest(key.encode(), EA_TOKEN.encode())

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(min(n, 65536)).decode("utf-8", "replace") if n else ""

    def _login(self, method, u):
        if os.environ.get("TG_SESSION") or LOGIN["client"] is None:
            return self._send(404, "login indisponible (TG_SESSION deja definie, ou demarrage en cours : reessaie dans 30 s)")
        form = {k: v[0] for k, v in parse_qs(self._body()).items()} if method == "POST" else {}
        key = form.get("key") or (parse_qs(u.query).get("key") or [""])[0]
        if not self._key_ok(key):
            return self._send(401, "cle invalide")
        if method == "POST":
            try:
                if form.get("reset"):
                    LOGIN.update(stage="phone", error="")
                elif LOGIN["stage"] == "phone" and form.get("phone"):
                    _run(login_send_code(form["phone"].strip()))
                elif LOGIN["stage"] == "code":
                    _run(login_sign_in(form.get("code", "").strip(), ""))
                elif LOGIN["stage"] == "password":
                    _run(login_sign_in("", form.get("password", "")))
                LOGIN["error"] = ""
            except Exception as ex:
                LOGIN["error"] = f"{type(ex).__name__}: {ex}"
        return self._send(200, login_page(key), ctype="text/html")

    def _route(self, method):
        u = urlsplit(self.path)
        head = method == "HEAD"
        if u.path == "/health" and method in ("GET", "HEAD"):
            age = time.time() - STATE["last_poll"] if STATE["last_poll"] else -1
            return self._send(200, f"ok ea_poll_age={int(age)}s", head)
        if u.path == "/login" and method in ("GET", "POST"):
            return self._login(method, u)
        if not self._key_ok(self.headers.get("X-Token", "")):
            return self._send(401, "unauthorized", head)
        out = OUT_DIR
        if u.path == "/poll" and method == "GET":
            STATE["last_poll"] = time.time()
            blocks = []
            for f in sorted(out.glob("cmd_*.txt"))[:MAX_POLL] if out.exists() else []:
                try:
                    blocks.append(f.read_text(encoding="ascii", errors="replace").strip() + f"\nfname={f.name}\n#END\n")
                except OSError:
                    continue
            return self._send(200, "".join(blocks))
        if u.path == "/ack" and method == "POST":
            name = (parse_qs(u.query).get("name") or [""])[0]
            if not NAME_RE.match(name):
                return self._send(400, "bad name")
            src = out / name
            if src.exists():
                (out / "done").mkdir(exist_ok=True)
                os.replace(src, out / "done" / name)
            return self._send(200, "ok")
        if u.path == "/report" and method == "POST":
            _atomic_write(out / "reports" / f"rep_{time.time_ns()}.txt", self._body().encode("cp1252", "replace"))
            return self._send(200, "ok")
        if u.path == "/account" and method == "POST":
            text = self._body().rstrip() + f"\nts={int(time.time())}\n"      # l'heure du serveur fait foi
            _atomic_write(out / "account.txt", text.encode("cp1252", "replace"))
            return self._send(200, "ok")
        return self._send(404, "not found", head)

    def do_GET(self):
        self._route("GET")

    def do_HEAD(self):
        self._route("HEAD")

    def do_POST(self):
        self._route("POST")


def start_http(port):
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


async def supervisor():
    global LOOP
    LOOP = asyncio.get_running_loop()
    if not (API_ID and API_HASH and EA_TOKEN):
        log.error("Variables manquantes sur Render : API_ID, API_HASH, EA_TOKEN")
        while True:
            await asyncio.sleep(3600)
    if not os.environ.get("TG_SESSION"):
        log.warning("TG_SESSION absente : ouvre  https://<ton-service>.onrender.com/login?key=<EA_TOKEN>  pour te connecter.")
        while True:
            try:
                await login_prepare()
                break
            except Exception:
                log.exception("Connexion Telegram impossible (API_ID / API_HASH corrects ?), nouvel essai dans 30 s")
                await asyncio.sleep(30)
        while True:
            await asyncio.sleep(3600)
    while True:                      # relance automatique si la gateway plante
        try:
            await main()
        except Exception:
            log.exception("Crash gateway, relance dans 10 s")
            await asyncio.sleep(10)


if __name__ == "__main__":
    if "--test" in sys.argv:
        # les anciens tests empilent des signaux sur les memes actifs : garde-fous neutralises pour eux
        CLUSTER_PCT, MAX_OPEN_PER_SYMBOL, MAX_OPEN_TOTAL, BURST_N = -1, 999, 999, 999
        RESULT_CARDS = DUP_NOTES = True
        sys.exit(0 if selftest() else 1)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    start_http(int(os.environ.get("PORT", "10000")))
    log.info("Serveur HTTP pret.")
    try:
        asyncio.run(supervisor())
    except KeyboardInterrupt:
        pass
