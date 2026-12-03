"""
Season-over-season analytics for the Analytics tab.

compare_masters() takes two parsed master sheets (see report_processor.parse_master):
the prior season and the upcoming season (the master currently saved on the server),
and returns a JSON-ready dict with retention, growth, enrollment shape, an estimated
revenue comparison, and the lost / new camper lists.

Campers are matched across seasons by name ("Last, First", case and punctuation
insensitive). Families are approximated by last name. Revenue is an estimate built
from the Rate Sheet's Regular (Final) tuition, before sibling and early season
discounts, so both seasons are priced at the same rates and the comparison is
apples to apples.
"""

import re
from collections import defaultdict

# Grade display order for the grade tables.
_GRADE_ORDER = ["PS", "PK", "K"] + [str(i) for i in range(1, 13)]


def _name_key(name: str) -> str:
    """Normalize 'Last, First' for cross-season matching."""
    s = str(name or "").lower()
    s = re.sub(r"[^a-z0-9, ]+", "", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _last_name(name: str) -> str:
    s = str(name or "")
    last = s.split(",")[0] if "," in s else s
    return re.sub(r"[^a-z0-9]+", "", last.lower())


def _grade_sort(g: str):
    g = str(g or "")
    if g in _GRADE_ORDER:
        return (0, _GRADE_ORDER.index(g))
    if g == "":
        return (2, 0)
    return (1, g)


def _pct(num, den):
    return round(100.0 * num / den, 1) if den else None


def _weeks_count(rec: dict) -> int:
    return sum(1 for w in (rec.get("weeks") or []) if int(w or 0))


def _days_count(rec: dict) -> int:
    return len(rec.get("days_sched") or "MTWRF")


def _days_bucket(rec: dict) -> str:
    n = _days_count(rec)
    if n >= 5:
        return "5 day"
    if n == 4:
        return "4 day"
    if n == 3:
        return "3 day"
    return "1 to 2 day"


def _age(rec: dict):
    a = rec.get("age")
    if isinstance(a, float) and a.is_integer():
        return int(a)
    return a if a is not None else ""


def _time_label(t) -> str:
    """datetime.time -> '7:30' style label used as a key in pricing.extended."""
    if t is None:
        return ""
    try:
        return f"{t.hour}:{t.minute:02d}"
    except AttributeError:
        return str(t)


def _bunk_camp_map(config: dict) -> dict:
    """bunk name -> camp name, from bunk_config."""
    out = {}
    for camp in (config or {}).get("camps", []):
        for b in camp.get("bunks", []):
            out[(b.get("name") or "").strip()] = camp.get("name") or ""
    return out


def is_staff_transport(rec: dict) -> bool:
    """Staff Transport rows are staff who ride the bus, not campers."""
    return "staff transport" in (rec.get("bunk") or "").lower()


def is_ft_cit(rec: dict, bunk_camp: dict | None = None) -> bool:
    """Full-time CITs: the oldest group. They cannot re-enroll the next season (aged out)."""
    bunk = (rec.get("bunk") or "").strip()
    if bunk.lower().startswith("ft cit"):
        return True
    camp = (bunk_camp or {}).get(bunk, "")
    return camp.lower().startswith("ft cit")


def _camp_for(rec: dict, bunk_camp: dict) -> str:
    bunk = (rec.get("bunk") or "").strip()
    if bunk in bunk_camp:
        return bunk_camp[bunk]
    bl = bunk.lower()
    if "ft cit" in bl:
        return "FT CITs"
    return "Unassigned" if not bunk else "Other"


# ---------------------------------------------------------------------------
# Revenue estimate (mirrors the Rate Sheet's Regular tuition rules)
# ---------------------------------------------------------------------------

class _Pricer:
    def __init__(self, pricing: dict):
        pricing = pricing or {}
        camp = pricing.get("camp") or {}
        tiers = camp.get("tiers") or {}
        self.final = {str(k): float(v or 0) for k, v in (tiers.get("Final") or {}).items()}
        self.mini = {str(k): float(v or 0) for k, v in (camp.get("mini") or {}).items()}
        self.day_mult = {str(k): float(v) for k, v in (camp.get("day_mult") or {"5": 1, "4": .88, "3": .8}).items()}
        a = pricing.get("assumptions") or {}
        self.junior_f = float(a.get("junior_pct", 90) or 90) / 100.0
        self.cit_f = 1 - float(a.get("cit_disc_pct", 33) or 33) / 100.0
        self.round_t = float(a.get("round_tuition", 25) or 25)
        self.transport = {str(k): float(v or 0) for k, v in ((pricing.get("transport") or {}).get("2way") or {}).items()}
        ext = pricing.get("extended") or {}
        self.ext_am = ext.get("am") or {}
        self.ext_pm = ext.get("pm") or {}
        # Numeric week tiers available (4..8 by default)
        self.week_tiers = sorted(int(k) for k in self.final if k.isdigit())
        self.has_rates = bool(self.week_tiers)

    def _rt(self, x: float) -> float:
        step = self.round_t or 1
        return round(x / step) * step

    def _days_key(self, rec: dict) -> str:
        n = _days_count(rec)
        return "5" if n >= 5 else ("4" if n == 4 else "3")

    def _base_5day(self, n_weeks: int) -> tuple:
        """(Regular 5-day tuition for n weeks, prorated flag)."""
        if n_weeks <= 0:
            return 0.0, False
        if str(n_weeks) in self.final:
            return self.final[str(n_weeks)], False
        if self.week_tiers:
            lo = self.week_tiers[0]
            if n_weeks < lo:
                # Shorter than the shortest tier: price at the shortest tier's weekly rate.
                return self.final[str(lo)] / lo * n_weeks, True
            hi = self.week_tiers[-1]
            return self.final[str(hi)] / hi * n_weeks, True
        return 0.0, True

    def tuition(self, rec: dict, camp: str) -> tuple:
        """(estimated Regular tuition, prorated flag) for one camper."""
        n = _weeks_count(rec)
        if n == 0 or not self.has_rates:
            return 0.0, False
        base5, prorated = self._base_5day(n)
        dk = self._days_key(rec)
        mult = self.day_mult.get(dk, 1.0)
        cl = (camp or "").lower()
        if cl.startswith("junior"):
            j5 = self._rt(self.junior_f * base5)
            t = j5 if dk == "5" else self._rt(j5 * mult)
        else:
            t = base5 if dk == "5" else self._rt(base5 * mult)
            if cl.startswith("ft cit"):
                t = self._rt(self.cit_f * t)
        return float(t), prorated

    def transport_fee(self, rec: dict) -> float:
        if not (rec.get("driver") or "").strip():
            return 0.0
        n = _weeks_count(rec)
        return self.transport.get(self._days_key(rec), 0.0) * n

    def extended_fee(self, rec: dict) -> float:
        n = _weeks_count(rec)
        if n == 0:
            return 0.0
        dk = self._days_key(rec)
        total = 0.0
        am = _time_label(rec.get("am_time"))
        pm = _time_label(rec.get("pm_time"))
        if am:
            row = self.ext_am.get(am) or self.ext_am.get(am.replace(":00", "")) or {}
            total += float(row.get(dk, 0) or 0) * n
        if pm:
            row = self.ext_pm.get(pm) or {}
            total += float(row.get(dk, 0) or 0) * n
        return total


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def compare_masters(prior: list, current: list, config: dict, families: list | None,
                    pricing: dict | None, prior_label: str = "Last season",
                    current_label: str = "Upcoming season") -> dict:
    bunk_camp = _bunk_camp_map(config)
    pricer = _Pricer(pricing)
    # Staff Transport rows are staff, not campers: drop them from both seasons.
    staff_prior = sum(1 for r in (prior or []) if is_staff_transport(r))
    staff_current = sum(1 for r in (current or []) if is_staff_transport(r))
    prior = [r for r in (prior or []) if not is_staff_transport(r)]
    current = [r for r in (current or []) if not is_staff_transport(r)]

    p_by = {}
    for r in prior:
        p_by.setdefault(_name_key(r.get("name")), r)
    c_by = {}
    for r in current:
        c_by.setdefault(_name_key(r.get("name")), r)
    p_keys, c_keys = set(p_by), set(c_by)
    returning_keys = p_keys & c_keys
    # Last season's FT CITs aged out: they cannot re-enroll, so they are neither lost nor part of
    # the retention denominator. (If one does show up again, they still count as returning.)
    aged_out_keys = {k for k, r in p_by.items() if is_ft_cit(r, bunk_camp)} - returning_keys
    eligible_keys = p_keys - aged_out_keys
    lost_keys = eligible_keys - returning_keys
    new_keys = c_keys - p_keys

    # Family contacts (current season data; used to decorate the lost list when a match exists)
    contact_by = {}
    for f in families or []:
        k = _name_key(f"{f.get('last', '')}, {f.get('first', '')}")
        if k and k not in contact_by:
            phone = f.get("primary_phone") or f.get("secondary_phone") or ""
            email = f.get("primary_email") or f.get("secondary_email") or ""
            contact_by[k] = {"phone": phone, "email": email}
    # Fallback: contacts by last name (siblings share a household)
    contact_by_last = {}
    for f in families or []:
        lk = _last_name(f"{f.get('last', '')},")
        if lk and lk not in contact_by_last:
            contact_by_last[lk] = {"phone": f.get("primary_phone") or f.get("secondary_phone") or "",
                                   "email": f.get("primary_email") or f.get("secondary_email") or ""}

    # ---- Families (approximated by last name); a family whose only campers aged out is not eligible ----
    p_fams = {_last_name(r.get("name")) for r in prior if _last_name(r.get("name"))}
    p_fams_eligible = {_last_name(p_by[k].get("name")) for k in eligible_keys if _last_name(p_by[k].get("name"))}
    c_fams = {_last_name(r.get("name")) for r in current if _last_name(r.get("name"))}
    ret_fams = p_fams_eligible & c_fams

    # ---- Camper weeks ----
    p_cw = sum(_weeks_count(r) for r in prior)
    c_cw = sum(_weeks_count(r) for r in current)

    headline = {
        "prior_campers": len(p_keys), "current_campers": len(c_keys),
        "aged_out": len(aged_out_keys), "eligible_prior": len(eligible_keys),
        "staff_excluded_prior": staff_prior, "staff_excluded_current": staff_current,
        "returning": len(returning_keys), "new": len(new_keys), "lost": len(lost_keys),
        "retention_pct": _pct(len(returning_keys), len(eligible_keys)),
        "new_pct": _pct(len(new_keys), len(c_keys)),
        "change": len(c_keys) - len(p_keys),
        "change_pct": _pct(len(c_keys) - len(p_keys), len(p_keys)),
        "prior_families": len(p_fams), "current_families": len(c_fams),
        "eligible_families": len(p_fams_eligible),
        "returning_families": len(ret_fams), "lost_families": len(p_fams_eligible - c_fams),
        "new_families": len(c_fams - p_fams),
        "family_retention_pct": _pct(len(ret_fams), len(p_fams_eligible)),
        "prior_camper_weeks": p_cw, "current_camper_weeks": c_cw,
        "prior_avg_weeks": round(p_cw / len(p_keys), 2) if p_keys else 0,
        "current_avg_weeks": round(c_cw / len(c_keys), 2) if c_keys else 0,
    }

    # ---- Retention by prior grade / camp / bunk ----
    def _ret_table(key_fn, sort_fn=None, label="key"):
        agg = defaultdict(lambda: {"prior": 0, "returned": 0})
        for k, r in p_by.items():
            if k in aged_out_keys:
                continue
            g = key_fn(r)
            agg[g]["prior"] += 1
            if k in returning_keys:
                agg[g]["returned"] += 1
        rows = []
        for g in sorted(agg, key=sort_fn or (lambda x: x)):
            a = agg[g]
            rows.append({label: g or "(blank)", "prior": a["prior"], "returned": a["returned"],
                         "lost": a["prior"] - a["returned"], "rate": _pct(a["returned"], a["prior"])})
        return rows

    retention_by_grade = _ret_table(lambda r: r.get("grade") or "", _grade_sort, "grade")
    retention_by_bunk = _ret_table(lambda r: r.get("bunk") or "", _bunk_sort, "bunk")

    # ---- Current season by grade (returning vs new) ----
    cg = defaultdict(lambda: {"current": 0, "returning": 0, "new": 0})
    for k, r in c_by.items():
        g = r.get("grade") or ""
        cg[g]["current"] += 1
        cg[g]["returning" if k in returning_keys else "new"] += 1
    current_by_grade = [{"grade": g or "(blank)", **cg[g]} for g in sorted(cg, key=_grade_sort)]

    # ---- By camp (both seasons) ----
    camps = defaultdict(lambda: {"prior": 0, "returned": 0, "aged_out": 0, "current": 0, "returning": 0,
                                 "new": 0, "prior_rev": 0.0, "current_rev": 0.0})
    for k, r in p_by.items():
        c = _camp_for(r, bunk_camp)
        camps[c]["prior"] += 1
        if k in returning_keys:
            camps[c]["returned"] += 1
        elif k in aged_out_keys:
            camps[c]["aged_out"] += 1
    for k, r in c_by.items():
        c = _camp_for(r, bunk_camp)
        camps[c]["current"] += 1
        camps[c]["returning" if k in returning_keys else "new"] += 1
    camp_order = [c.get("name") for c in (config or {}).get("camps", [])]

    def _camp_sort(name):
        return (camp_order.index(name) if name in camp_order else len(camp_order), name)

    # ---- Revenue estimate ----
    prorated = 0
    rev = {"prior_tuition": 0.0, "current_tuition": 0.0,
           "prior_transport": 0.0, "current_transport": 0.0,
           "prior_extended": 0.0, "current_extended": 0.0,
           "returning_tuition": 0.0, "new_tuition": 0.0, "lost_tuition": 0.0}
    p_tui = {}
    for k, r in p_by.items():
        c = _camp_for(r, bunk_camp)
        t, pr = pricer.tuition(r, c)
        prorated += int(pr)
        p_tui[k] = t
        rev["prior_tuition"] += t
        rev["prior_transport"] += pricer.transport_fee(r)
        rev["prior_extended"] += pricer.extended_fee(r)
        camps[c]["prior_rev"] += t
        if k in lost_keys:
            rev["lost_tuition"] += t
    c_tui = {}
    for k, r in c_by.items():
        c = _camp_for(r, bunk_camp)
        t, pr = pricer.tuition(r, c)
        prorated += int(pr)
        c_tui[k] = t
        rev["current_tuition"] += t
        rev["current_transport"] += pricer.transport_fee(r)
        rev["current_extended"] += pricer.extended_fee(r)
        camps[c]["current_rev"] += t
        rev["returning_tuition" if k in returning_keys else "new_tuition"] += t
    rev = {k: round(v) for k, v in rev.items()}
    rev["prior_total"] = rev["prior_tuition"] + rev["prior_transport"] + rev["prior_extended"]
    rev["current_total"] = rev["current_tuition"] + rev["current_transport"] + rev["current_extended"]
    rev["change"] = rev["current_total"] - rev["prior_total"]
    rev["change_pct"] = _pct(rev["change"], rev["prior_total"])
    rev["prorated_campers"] = prorated
    rev["has_rates"] = pricer.has_rates
    rev["prior_avg_tuition"] = round(rev["prior_tuition"] / len(p_keys)) if p_keys else 0
    rev["current_avg_tuition"] = round(rev["current_tuition"] / len(c_keys)) if c_keys else 0

    by_camp = []
    for name in sorted(camps, key=_camp_sort):
        a = camps[name]
        eligible = a["prior"] - a["aged_out"]
        by_camp.append({"camp": name, "prior": a["prior"], "returned": a["returned"], "aged_out": a["aged_out"],
                        "lost": eligible - a["returned"], "rate": _pct(a["returned"], eligible),
                        "current": a["current"], "returning": a["returning"], "new": a["new"],
                        "change": a["current"] - a["prior"],
                        "prior_rev": round(a["prior_rev"]), "current_rev": round(a["current_rev"]),
                        "rev_change": round(a["current_rev"] - a["prior_rev"])})

    # ---- Enrollment shape ----
    per_week = []
    for i in range(8):
        pw = sum(1 for r in prior if i < len(r.get("weeks") or []) and int(r["weeks"][i] or 0))
        cw = sum(1 for r in current if i < len(r.get("weeks") or []) and int(r["weeks"][i] or 0))
        per_week.append({"week": i + 1, "prior": pw, "current": cw, "change": cw - pw})
    dist = []
    for n in range(1, 9):
        dist.append({"weeks": n,
                     "prior": sum(1 for r in prior if _weeks_count(r) == n),
                     "current": sum(1 for r in current if _weeks_count(r) == n)})
    days = []
    for b in ("5 day", "4 day", "3 day", "1 to 2 day"):
        pd_ = sum(1 for r in prior if _days_bucket(r) == b)
        cd_ = sum(1 for r in current if _days_bucket(r) == b)
        if pd_ or cd_:
            days.append({"days": b, "prior": pd_, "current": cd_,
                         "prior_pct": _pct(pd_, len(prior)), "current_pct": _pct(cd_, len(current))})
    services = {
        "am": {"prior": sum(1 for r in prior if r.get("am_time")),
               "current": sum(1 for r in current if r.get("am_time"))},
        "pm": {"prior": sum(1 for r in prior if r.get("pm_time")),
               "current": sum(1 for r in current if r.get("pm_time"))},
        "transport": {"prior": sum(1 for r in prior if (r.get("driver") or "").strip()),
                      "current": sum(1 for r in current if (r.get("driver") or "").strip())},
    }
    for v in services.values():
        v["prior_pct"] = _pct(v["prior"], len(prior))
        v["current_pct"] = _pct(v["current"], len(current))

    # ---- Lists ----
    def _contact(k, name):
        c = contact_by.get(k) or contact_by_last.get(_last_name(name)) or {}
        return c.get("phone", ""), c.get("email", "")

    lost = []
    for k in lost_keys:
        r = p_by[k]
        phone, email = _contact(k, r.get("name"))
        lost.append({"name": r.get("name", ""), "bunk": r.get("bunk", ""),
                     "camp": _camp_for(r, bunk_camp), "grade": r.get("grade", ""),
                     "age": _age(r), "weeks": _weeks_count(r),
                     "tuition": round(p_tui.get(k, 0)), "phone": phone, "email": email})
    lost.sort(key=lambda x: (_bunk_sort(x["bunk"]), x["name"].lower()))
    new = []
    for k in new_keys:
        r = c_by[k]
        new.append({"name": r.get("name", ""), "bunk": r.get("bunk", ""),
                    "camp": _camp_for(r, bunk_camp), "grade": r.get("grade", ""),
                    "age": _age(r), "weeks": _weeks_count(r),
                    "tuition": round(c_tui.get(k, 0)),
                    "sibling_returning": _last_name(r.get("name")) in p_fams})
    new.sort(key=lambda x: (_bunk_sort(x["bunk"]), x["name"].lower()))

    return {
        "labels": {"prior": prior_label, "current": current_label},
        "headline": headline,
        "retention_by_grade": retention_by_grade,
        "current_by_grade": current_by_grade,
        "retention_by_bunk": retention_by_bunk,
        "by_camp": by_camp,
        "per_week": per_week,
        "weeks_distribution": dist,
        "days_mix": days,
        "services": services,
        "revenue": rev,
        "lost": lost,
        "new": new,
    }


def _bunk_sort(bunk_name):
    b = str(bunk_name or "").strip()
    bl = b.lower()
    m = re.match(r"^(\d+)", b)
    if m:
        return (0, int(m.group(1)), bl)
    if "ft cit" in bl:
        return (1, 0, bl)
    if not b:
        return (3, 1, bl)
    return (2, 0, bl)


# ---------------------------------------------------------------------------
# Family map: households geocoded to street addresses (US Census batch geocoder),
# zip code centers as the fallback for addresses that do not match.
# ---------------------------------------------------------------------------

CAMP_ZIP = "18976"   # Elbow Lane Day Camp, Warrington PA (zip centroid, used as the camp marker)
CENSUS_BATCH_URL = "https://geocoding.geo.census.gov/geocoder/locations/addressbatch"


def _zip5(z) -> str:
    """'18976-1234' / '18976.0' / 18976 -> '18976'."""
    s = str(z or "").strip()
    s = re.sub(r"\.0+$", "", s)
    if s.isdigit() and len(s) < 5:
        s = s.zfill(5)
    m = re.match(r"^(\d{5})", s)
    return m.group(1) if m else ""


def households_from_families(families: list) -> list:
    """One record per household, grouped like the Families tab (family or last name,
    address, zip, primary parent). Each has a geocode key built from the street address."""
    out = {}
    for r in families or []:
        fam = (r.get("family") or r.get("last") or "").strip()
        addr = (r.get("address") or "").strip()
        city = (r.get("city") or "").strip()
        state = (r.get("state") or "").strip().upper()
        z = _zip5(r.get("zip"))
        prim = f"{r.get('primary_first') or ''} {r.get('primary_last') or ''}".strip()
        key = "|".join([fam.lower(), addr.lower(), z, prim.lower()])
        h = out.get(key)
        if not h:
            h = out[key] = {"key": key, "name": fam, "address": addr, "city": city, "state": state,
                            "zip": z, "campers": 0, "geo_key": geocode_key(addr, city, state, z),
                            "members": []}
        h["campers"] += 1
        nk = _name_key(f"{r.get('last') or ''}, {r.get('first') or ''}")
        if nk and nk not in h["members"]:
            h["members"].append(nk)
    return list(out.values())


def master_name_keys(records: list) -> set:
    """Normalized name keys for a parsed master (to tag households by season)."""
    return {_name_key(r.get("name")) for r in records or [] if r.get("name") and not is_staff_transport(r)}


def geocode_key(address: str, city: str, state: str, zip5: str) -> str:
    """Cache key for one street address. Empty when there is no street address to geocode."""
    a = re.sub(r"\s+", " ", str(address or "").strip().lower())
    if not a:
        return ""
    return "|".join([a, str(city or "").strip().lower(), str(state or "").strip().lower(), str(zip5 or "")])


def census_batch_csv(items: list) -> str:
    """CSV body for the Census batch geocoder: id,street,city,state,zip (no header)."""
    import csv
    import io
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    for i, h in enumerate(items):
        w.writerow([str(i), h.get("address", ""), h.get("city", ""), h.get("state", ""), h.get("zip", "")])
    return buf.getvalue()


def parse_census_batch(text: str) -> dict:
    """Parse the Census batch response. Returns {row_id: {lat, lon, exact, matched}} for matches
    and {row_id: None} for rows that did not match (so the caller can record the miss)."""
    import csv
    import io
    out = {}
    for row in csv.reader(io.StringIO(text)):
        if not row:
            continue
        rid = row[0].strip()
        status = (row[2].strip().lower() if len(row) > 2 else "")
        if status == "match" and len(row) > 5 and "," in row[5]:
            try:
                lon_s, lat_s = row[5].split(",")[:2]
                out[rid] = {"lat": round(float(lat_s), 6), "lon": round(float(lon_s), 6),
                            "exact": (row[3].strip().lower() == "exact") if len(row) > 3 else False,
                            "matched": row[4].strip() if len(row) > 4 else ""}
                continue
            except ValueError:
                pass
        out[rid] = None
    return out


def family_map_data(families: list, centroids: dict, geocodes: dict | None = None,
                    prior_names: set | None = None, current_names: set | None = None) -> dict:
    """Points for the Family Map.

    Each household becomes one point: at its geocoded street address when the cache has one,
    else at its zip code center (flagged approx). centroids: {zip: [lat, lon, city, state]};
    geocodes: {geo_key: {"lat", "lon", "exact", ...} or {"status": "none"}}.
    prior_names / current_names: name keys from last season's and the upcoming season's masters;
    each household is tagged "current" (a camper is on the upcoming master), "prior" (only on
    last season's) or "none" (contacts on file, on neither).
    """
    geocodes = geocodes or {}
    prior_names = prior_names or set()
    current_names = current_names or set()
    hh = households_from_families(families)
    points, unmapped = [], []
    n_street = n_zip = n_pending = n_failed = 0
    seasons = {"current": 0, "prior": 0, "none": 0, "returning": 0}
    by_zip = {}
    for h in hh:
        in_cur = any(m in current_names for m in h["members"])
        in_pri = any(m in prior_names for m in h["members"])
        season = "current" if in_cur else ("prior" if in_pri else "none")
        seasons[season] += 1
        if in_cur and in_pri:
            seasons["returning"] += 1
        g = geocodes.get(h["geo_key"]) if h["geo_key"] else None
        lat = lon = None
        approx = False
        if g and g.get("lat") is not None:
            lat, lon = g["lat"], g["lon"]
            n_street += 1
        else:
            if h["geo_key"]:
                if g is None:
                    n_pending += 1
                else:
                    n_failed += 1
            c = centroids.get(h["zip"]) if h["zip"] else None
            if c:
                lat, lon, approx = c[0], c[1], True
                n_zip += 1
        a = by_zip.setdefault(h["zip"], {"families": 0, "campers": 0, "prior": 0, "current": 0,
                                         "cities": defaultdict(int)})
        a["families"] += 1
        a["campers"] += h["campers"]
        if in_pri:
            a["prior"] += 1
        if in_cur:
            a["current"] += 1
        if h["city"]:
            a["cities"][h["city"].title()] += 1
        if lat is None:
            unmapped.append({"name": h["name"], "address": h["address"], "city": h["city"],
                             "zip": h["zip"] or "(blank)", "campers": h["campers"], "season": season})
            continue
        points.append({"name": h["name"], "address": h["address"], "city": h["city"], "state": h["state"],
                       "zip": h["zip"], "lat": lat, "lon": lon, "campers": h["campers"], "approx": approx,
                       "season": season, "returning": in_cur and in_pri})
    total_f = len(hh)
    areas = []
    for z, a in by_zip.items():
        city_hint = max(a["cities"], key=a["cities"].get) if a["cities"] else ""
        c = centroids.get(z) if z else None
        areas.append({"zip": z or "(blank)", "city": (c[2] if c else "") or city_hint,
                      "state": (c[3] if c else ""), "families": a["families"], "campers": a["campers"],
                      "prior": a["prior"], "current": a["current"], "change": a["current"] - a["prior"]})
    areas.sort(key=lambda x: (-x["families"], -x["campers"], x["zip"]))
    run = 0
    for ar in areas:
        ar["share_pct"] = _pct(ar["families"], total_f)
        run += ar["families"]
        ar["cum_pct"] = _pct(run, total_f)
    unmapped.sort(key=lambda x: (x["zip"], x["name"].lower()))
    camp = centroids.get(CAMP_ZIP)
    return {
        "total_families": total_f, "total_campers": sum(h["campers"] for h in hh),
        "street_level": n_street, "zip_level": n_zip, "pending": n_pending, "not_found": n_failed,
        "unmapped_families": len(unmapped),
        "seasons": seasons, "has_seasons": bool(prior_names or current_names),
        "points": points, "areas": areas, "unmapped": unmapped,
        "camp": {"lat": camp[0], "lon": camp[1], "label": "Elbow Lane Day Camp (Warrington, PA)"} if camp else None,
    }


# ---------------------------------------------------------------------------
# Bunk Snapshot report -> master sheet (for loading a past season when the export is gone)
# ---------------------------------------------------------------------------

MASTER_HEADER = ["#", "Last", "First", "Bunk", "Session", "Age", "Grade",
                 "Monday", "Tuesday", "Wednesday", "Thursday", "Friday",
                 "Enrollment extra names", "Driver"]


def is_bunk_snapshot(file_bytes: bytes) -> bool:
    """True when the bytes are an xlsx Bunk Snapshot report (a Report sheet whose bunk blocks
    start with a 'Child, #1 .. #8' header row)."""
    if file_bytes[:4] != b"PK\x03\x04":
        return False
    try:
        import io
        from openpyxl import load_workbook
        wb = load_workbook(io.BytesIO(file_bytes), read_only=True, data_only=True)
        ws = wb["Report"] if "Report" in wb.sheetnames else wb.worksheets[0]
        for i, row in enumerate(ws.iter_rows(values_only=True, max_row=6)):
            cells = [str(c).strip() if c is not None else "" for c in row]
            if cells and cells[0] == "Child" and "#1" in cells and "#8" in cells:
                return True
        return False
    except Exception:
        return False


def snapshot_to_master_rows(file_bytes: bytes) -> tuple:
    """Rebuild master sheet rows from a Bunk Snapshot report. Returns (rows, warnings);
    rows[0] is the header. Extended care and driver columns are blank (not in the report)."""
    import io
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(file_bytes), read_only=True, data_only=True)
    ws = wb["Report"] if "Report" in wb.sheetnames else wb.worksheets[0]
    out, warnings = [list(MASTER_HEADER)], []
    bunk, n = "", 0
    for raw in ws.iter_rows(values_only=True):
        r = list(raw) + [None] * (16 - len(raw))
        first = r[0]
        if first is None or str(first).strip() == "":
            continue
        label = str(first).strip()
        if label == "Child" or label.startswith("Total:"):
            continue
        week_cells = r[1:9]
        if all(c is None for c in week_cells):
            bunk = label
            continue
        if not all(c in (0, 1, 0.0, 1.0, None) for c in week_cells):
            warnings.append(f"skipped unexpected row: {r[:4]}")
            continue
        weeks = [int(c or 0) for c in week_cells]
        session = ", ".join(f"Week {i + 1}" for i, w in enumerate(weeks) if w)
        days = [("Yes" if r[9 + i] else "No") for i in range(5)]
        if "," in label:
            last, firstname = [x.strip() for x in label.split(",", 1)]
        else:
            parts = label.split()
            last, firstname = (parts[-1], " ".join(parts[:-1])) if len(parts) > 1 else (label, "")
            warnings.append(f"name without a comma, split as Last='{last}' First='{firstname}'")
        age, grade = r[14], r[15]
        fmt = lambda v: "" if v is None else (str(int(v)) if isinstance(v, float) and v.is_integer() else str(v))
        n += 1
        out.append([str(n), last, firstname, bunk, session, fmt(age), fmt(grade)] + days + ["", ""])
    return out, warnings


def snapshot_to_master_csv(file_bytes: bytes) -> bytes:
    """Bunk Snapshot report bytes -> master sheet CSV bytes."""
    import csv
    import io
    rows, _ = snapshot_to_master_rows(file_bytes)
    buf = io.StringIO()
    csv.writer(buf, lineterminator="\n").writerows(rows)
    return buf.getvalue().encode("utf-8")


def lost_csv(data: dict) -> str:
    """CSV text of the lost camper list (for the download button)."""
    import csv
    import io
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["Camper", "Bunk", "Camp", "Grade", "Age", "Weeks", "Est. tuition", "Phone", "Email"])
    for r in data.get("lost", []):
        w.writerow([r["name"], r["bunk"], r["camp"], r["grade"], r["age"], r["weeks"],
                    r["tuition"], r["phone"], r["email"]])
    return buf.getvalue()
