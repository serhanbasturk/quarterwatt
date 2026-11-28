"""v1.3: research methods (profile cost, price shape, load shifting, storage,
information), research panel, dated price limits, renewables sum, market rules."""
import sys, os, json, time, warnings
sys.path.insert(0, os.getcwd())
import numpy as np, pandas as pd
from scipy.optimize import linprog
import quarterwatt as qw
warnings.simplefilter("error")                      # every warning = failure
warnings.filterwarnings("ignore", message="The 'generic' unit for NumPy timedelta")   # pandas 2.3 with numpy >= 2.5: raised inside pd.Timedelta
qw.USE_GOOGLE_DRIVE = False
TZ = "Europe/Berlin"
rng = np.random.default_rng(7)

# ---------------------------------------------------------------- pure methods
idx = pd.date_range(pd.Timestamp("2025-03-01", tz=TZ), pd.Timestamp("2025-11-10", tz=TZ), freq="15min", inclusive="left")
h = np.asarray(idx.hour + idx.minute / 60)
p = pd.Series(60 + 40 * np.cos((h - 19) / 24 * 2 * np.pi) - 50 * np.exp(-((h - 13) / 2.5) ** 2) + rng.normal(0, 12, len(idx)), index=idx)
p.iloc[5000:5040] = np.nan                           # ten hours without a price on 22.04.
L = pd.Series(100 + 30 * np.sin((h - 9) / 24 * 2 * np.pi) + rng.normal(0, 5, len(idx)), index=idx)

r = qw.profile_cost(L, p)
print("M1 identity pcf-1 = corr*cv*cv:", abs(r["pcf"] - 1 - r["corr"] * r["cv_load"] * r["cv_price"]) < 1e-12,
      "| flat profile:", round(qw.profile_cost(pd.Series(1.0, index=idx), p)["pcf"], 10),
      "| coverage:", round(r["coverage"], 4), "| empty load:", np.isnan(qw.profile_cost(L * np.nan, p)["pcf"]))

days, PM = qw.day_matrix(p)
LM = qw.day_matrix(L)[1]
by = qw.shift_value(L, p, share=0.2, cap=1.3, by_day=True)
worst = 0.0
for d in ["2025-03-30", "2025-10-26", "2025-06-15", "2025-08-01", "2025-11-09"]:      # incl. both clock changes
    i = days.get_loc(pd.Timestamp(d)); ok = ~np.isnan(PM[i]) & ~np.isnan(LM[i]); pe, l = PM[i][ok], LM[i][ok]
    lo = 0.8 * l; hi = np.maximum(1.3 * l.mean(), lo)
    lp = linprog(pe, A_eq=np.ones((1, len(l))), b_eq=[l.sum()], bounds=list(zip(lo, hi)), method="highs")
    worst = max(worst, abs(lp.fun * 0.25 - by.loc[d, "cost_flex"]) / abs(lp.fun * 0.25))
tot = qw.shift_value(L, p, share=0.2, cap=1.3)
print("M2 shift = linear program:", worst < 1e-9, "| day lengths:", sorted(set((~np.isnan(qw.day_matrix(pd.Series(1.0, index=idx))[1])).sum(axis=1).tolist())),
      "| day with gaps left out:", bool(by.loc["2025-04-22"].isna().all()), "| saving > 0:", tot["saving"] > 0,
      "| more share, more saving:", qw.shift_value(L, p, share=0.3, cap=1.3)["saving"] > tot["saving"],
      "| share 0:", abs(qw.shift_value(L, p, share=0.0)["saving"]) < 1e-12)

lag = qw.lagged_price(p, 7)
t = pd.Timestamp("2025-04-02 13:15", tz=TZ)
naive = qw.shift_value(L, p, share=0.2, cap=1.3, plan=lag)
print("M3 lag keeps the clock time across the clock change:", lag[t] == p[pd.Timestamp("2025-03-26 13:15", tz=TZ)],
      "| first week empty:", bool(lag.iloc[:96 * 7].isna().all()), "| naive <= informed:", naive["saving"] <= tot["saving"],
      "| capture in (0,1):", 0 < qw.capture_ratio(naive["saving"], qw.shift_value(L[lag.notna()], p[lag.notna()], share=0.2, cap=1.3)["saving"]) < 1)

i24 = pd.date_range(pd.Timestamp("2025-06-02", tz=TZ), periods=24, freq="1h")
two = pd.Series([10.0] * 12 + [110.0] * 12, index=i24)
eta = np.sqrt(0.88)
sv = qw.storage_value(two, hours=2, rte=0.88, cycles=1)
print("M4 storage, two-price day:", round(sv["revenue"], 4), "= analytic", round(2 * eta * 110 - 2 / eta * 10, 4), "| cycles:", round(sv["cycles"], 6),
      "| flat price:", abs(qw.storage_value(pd.Series(50.0, index=i24))["revenue"]) < 1e-9)
c, d = qw.storage_dispatch(p.loc["2025-06-15"].to_numpy() - 80, 0.25)                  # day with negative prices
soc = np.cumsum((eta * c - d / eta) * 0.25)
print("M5 dispatch feasible:", bool(soc.min() > -1e-7 and soc.max() < 2 + 1e-7), "| ends empty:", abs(soc[-1]) < 1e-7,
      "| converter:", bool((c + d).max() <= 1 + 1e-9), "| cycle limit:", bool(d.sum() * 0.25 / eta / 2 <= 1 + 1e-7))
pp = p.loc["2025-06-01":"2025-06-30"]
v1, v2, v3 = (qw.storage_value(pp)["revenue"], qw.storage_value(pp, cycles=2)["revenue"], qw.storage_value(pp, rte=1.0)["revenue"])
v7 = qw.storage_value(pp, plan=lag.reindex(pp.index))["revenue"]
ph = pp.resample("1h").mean()
ph15 = ph.reindex(pp.index).ffill()
print("M6 more cycles:", v2 > v1, "| lossless:", v3 > v1, "| week-old plan:", 0 < v7 < v1,
      "| hourly prices on a 15-min grid:", abs(qw.storage_value(ph)["revenue"] - qw.storage_value(ph15)["revenue"]) < 1e-9,
      "| 15-min worth more than hourly blocks:", v1 > qw.storage_value(qw.hourly_blocks(pp))["revenue"])

iy = pd.date_range(pd.Timestamp("2025-01-01", tz=TZ), pd.Timestamp("2026-01-01", tz=TZ), freq="1h", inclusive="left")
hol = pd.Series(0, index=iy); hol[iy.normalize() == pd.Timestamp("2025-05-01", tz=TZ)] = 1
print("M7 profile hours:", {k: int(qw.reference_profile(iy, k).sum()) for k in ["baseload", "single_shift", "two_shift", "night_shift"]},
      "| holiday off:", qw.reference_profile(iy, "single_shift", hol)["2025-05-01"].sum(),
      "| no night shift into the day after a holiday:", qw.reference_profile(iy, "night_shift", hol)["2025-05-02 00:00":"2025-05-02 05:00"].sum(),
      "| Fri night runs into Sat:", qw.reference_profile(iy, "night_shift")["2025-05-03 00:00":"2025-05-03 05:00"].sum())

clock = pd.Series(np.asarray(iy.hour, dtype=float) + 10, index=iy)                    # price = clock hour + 10
sh = qw.price_shape(clock)
print("M8 shape of price = hour + 10:", {k: float(sh[k].median()) for k in ["p_night", "p_morning", "p_midday", "p_evening", "spread", "spread_h", "rank_d1", "rank_d7"]},
      "| pcf single shift:", round(qw.profile_cost(qw.reference_profile(iy, "single_shift"), clock)["pcf"], 4), "= 22/21.5")

tie = pd.Series(np.tile([30.0, 30.0, 30.0, 30.0, 80.0, 80.0], 4), index=i24)            # plan with equal prices
true = pd.Series(np.arange(24, dtype=float), index=i24)
load24 = pd.Series(np.linspace(1, 3, 24), index=i24)
fwd = qw.shift_value(load24, true, share=0.3, cap=1.2, plan=tie, by_day=True)
rev = qw.shift_value(load24.iloc[::-1].set_axis(i24), true.iloc[::-1].set_axis(i24), share=0.3, cap=1.2, plan=tie.iloc[::-1].set_axis(i24), by_day=True)
try:
    qw.shift_value(load24, true, cap=0.5); refused = False
except ValueError:
    refused = True
c1, d1 = qw.storage_dispatch(tie.to_numpy()); c2, d2 = qw.storage_dispatch(tie.to_numpy())
print("M9 equal plan prices: order of the intervals does not matter:", abs(float(fwd["cost_flex"].iloc[0]) - float(rev["cost_flex"].iloc[0])) < 1e-9,
      "| energy kept:", abs(float(fwd["energy"].iloc[0]) - load24.sum()) < 1e-9, "| cap < 1 refused:", refused, "| storage schedule unique:", bool(np.allclose(c1, c2) and np.allclose(d1, d2)))
gap = p.copy(); gap.loc["2025-10-22 10:15":"2025-10-22 10:45"] = np.nan
lg = qw.lagged_price(gap, 7)
hb = qw.hourly_blocks(gap)
fall = pd.Series(50.0, index=pd.date_range(pd.Timestamp("2024-10-27", tz=TZ), pd.Timestamp("2024-10-28", tz=TZ), freq="1h", inclusive="left")); fall.iloc[3] = -20.0
sf = qw.price_shape(fall)
misaligned = qw.profile_cost(L.resample("1h").mean(), p)
print("M10 a real gap is not filled by the lag:", int(lg.loc["2025-10-29 10:15":"2025-10-29 10:45"].isna().sum()), "| skipped hour is:", bool(qw.lagged_price(p, 7).loc["2025-04-06 02:00":"2025-04-06 02:45"].notna().all()),
      "| hour with a missing quarter has no block price:", int(hb.loc["2025-10-22 10:00":"2025-10-22 10:45"].isna().sum()),
      "| 25-hour day:", float(sf["spread"].iloc[0]), float(sf["spread_h"].iloc[0]), "| hourly load on 15-min prices, coverage:", round(misaligned["coverage"], 2),
      "| night shift, first morning (a Monday / a Tuesday):", qw.reference_profile(iy[iy >= pd.Timestamp("2025-01-06", tz=TZ)], "night_shift").iloc[:6].sum(), qw.reference_profile(iy[iy >= pd.Timestamp("2025-01-07", tz=TZ)], "night_shift").iloc[:6].sum())
# M11 the solver ends without a verdict (seen on real data, HiGHS status 15): the other algorithms give the
#     same schedule; a day no algorithm solves is left out and reported, it does not stop the run
import scipy.optimize as _so
_real, _calls = _so.linprog, []
class _NoVerdict: status = 4; message = "HiGHS Status 15: model_status is Unknown"; x = None
p11 = np.random.default_rng(11).normal(50, 30, 24)
ref11 = qw.storage_dispatch(p11)
def _first_fails(*a, **k):
    _calls.append(k["method"])
    return _NoVerdict() if k["method"] == "highs" else _real(*a, **k)
_so.linprog = _first_fails
alt11 = qw.storage_dispatch(p11)
_so.linprog = lambda *a, **k: _NoVerdict()
i11 = pd.date_range("2025-03-01", "2025-03-04", freq="1h", inclusive="left", tz=TZ)
d11 = qw.storage_value(pd.Series(np.random.default_rng(12).normal(50, 30, len(i11)), index=i11), by_day=True)
_so.linprog = _real
print("M11 second algorithm:", _calls, "| same schedule:", bool(np.allclose(ref11[0], alt11[0], atol=1e-6) and np.allclose(ref11[1], alt11[1], atol=1e-6)),
      "| unsolved days left out:", int(d11["revenue"].isna().sum()))

# ------------------------------------------------- pipeline rules (price limits, renewables sum)
qw.configure("DE")
times = pd.DatetimeIndex([pd.Timestamp(x, tz=TZ) for x in ["2021-06-01 12:00", "2022-05-10 23:00", "2022-05-11 00:00", "2023-06-01 12:00",
                                                           "2026-05-28 23:00", "2026-05-29 00:00", "2026-07-01 12:00"]])
f = pd.DataFrame({"P_DA": [3500.0, 3500.0, 3500.0, 4500.0, -550.0, -550.0, -650.0], "P_DA_FR": [2999.0, -500.0, 4000.0, 4000.0, -500.0, -600.0, -600.0]}, index=times)
log = {}
g = qw.apply_price_bounds(f.copy(), log)
print("P1 kept after the limits of the delivery day:", g["P_DA"].notna().astype(int).tolist(), g["P_DA_FR"].notna().astype(int).tolist(),
      "| removed:", sum(x["n"] for x in log["price_bound_removed"]))
qw.configure("TR")
print("P1 TR untouched:", int(qw.apply_price_bounds(f.copy(), {})["P_DA"].notna().sum()))

qw.configure("FR")
ih = pd.date_range(pd.Timestamp("2021-01-01", tz=TZ), pd.Timestamp("2025-01-01", tz=TZ), freq="1h", inclusive="left")
z = pd.DataFrame({"P_DA": 50.0, "Load_Actual": 1000.0, "Gen_Solar": 100.0, "Gen_Wind_Onshore": 200.0}, index=ih)
z["Gen_Wind_Offshore"] = np.where(ih >= pd.Timestamp("2023-06-01", tz=TZ), 15.0, np.nan)   # a small new offshore fleet, reported late
z["Gen_Marine"] = np.nan
z.loc["2024-03-01":"2024-03-02", "Gen_Solar"] = np.nan                                  # a real gap
z.loc[ih < pd.Timestamp("2022-01-01", tz=TZ), "Gen_Solar"] = np.nan                     # solar reported from 2022
d = qw.add_derived(z.copy())
yr = qw._monthly(d, "FR", "Y").set_index("year")
print("P2 VRE by year:", d["VRE_Generation"].groupby(d.index.year).mean().round(1).tolist(), "| gap stays empty:", int(d.loc["2024-03-01":"2024-03-02", "VRE_Generation"].notna().sum()),
      "| residual 2023-01:", float(d.loc["2023-01-15 12:00", "Residual_Load"]), "| types:", sorted(d["VRE_Types_Reporting"].unique().tolist()))
print("P2 panel:", {c: yr[c].round(3).tolist() for c in ["VRE_share", "solar_share", "wind_share", "VRE_share_lb", "VRE_types_min", "VRE_types_zone"]}, "| hours 2021:", int(yr.loc["2021", "VRE_hours"]), int(yr.loc["2021", "Load_hours"]))
e = z.copy(); e["Gen_Wind_Offshore"] = np.nan                                           # column that never reports
big = z.copy(); big["Gen_Wind_Offshore"] = np.where(ih >= pd.Timestamp("2023-06-01", tz=TZ), 150.0, np.nan)   # a large fleet whose series starts late
print("P2 empty column ignored:", float(qw.add_derived(e)["VRE_Generation"].loc["2023-01-15 12:00"]), "| no VRE columns:", qw.vre_parts(z[["P_DA", "Load_Actual"]]) is None,
      "| large late series is not assumed zero:", bool(np.isnan(qw.add_derived(big)["VRE_Generation"].loc["2023-01-15 12:00"])), float(qw.add_derived(big)["VRE_Generation"].loc["2023-07-15 12:00"]))

# ------------------------------------------------- research panel on a small lake
end = pd.Timestamp.now(tz=TZ).normalize() - pd.Timedelta(days=2)


def zone(code, extra=None, load=True):
    qw.configure(code)
    out = os.path.join(qw.resolve_base_dir(), "output"); os.makedirs(os.path.join(out, "raw_combined"), exist_ok=True)
    i = pd.date_range(pd.Timestamp("2025-01-01", tz=TZ), end, freq="15min", inclusive="left")
    hh = np.asarray(i.hour + i.minute / 60)
    hourly_price = pd.Series(70 + 35 * np.cos((np.floor(hh) - 19) / 24 * 2 * np.pi) - 45 * np.exp(-((np.floor(hh) - 13) / 2.5) ** 2), index=i)
    seed = {"DE": 11, "IT": 12}[code]                      # one generator per series: the values of a day do not depend on today's date
    noise_h = pd.Series(np.random.default_rng(seed).normal(0, 10, len(i)), index=i).groupby(i.tz_convert("UTC").floor("h")).transform("first")
    noise_q = pd.Series(np.random.default_rng(seed + 100).normal(0, 8, len(i)), index=i).where(i >= pd.Timestamp("2025-10-01", tz=TZ), 0.0)   # 15-min prices since 10/2025
    df = pd.DataFrame({"P_DA": hourly_price + noise_h + noise_q}, index=i)
    df.index.name = "timestamp"
    if load:
        df["Load_Actual"] = 50000 + 8000 * np.sin((hh - 9) / 24 * 2 * np.pi)
        df["Gen_Solar"] = np.clip(np.sin((hh - 6) / 12 * np.pi), 0, None) * 20000
        df["Gen_Wind_Onshore"] = 9000.0
    if extra:
        extra(df)
    m = qw.add_derived(df)
    m.to_parquet(os.path.join(out, f"{qw.DATASET_NAME}_15min.parquet"))
    qw.add_derived(df.drop(columns=[c for c in df.columns if c not in ("P_DA", "P_DA_IT_SUD", "Load_Actual", "Gen_Solar", "Gen_Wind_Onshore")]).resample("1h").mean()).to_parquet(os.path.join(out, f"{qw.DATASET_NAME}_1h.parquet"))
    with open(os.path.join(out, "manifest.json"), "w") as fh:
        json.dump({"failures": [], "gap_months_remaining": 0, "datasets": {}}, fh)
    return out


def one_gap(df):
    df.loc[pd.Timestamp("2025-11-05 10:15", tz=TZ), "P_DA"] = np.nan                    # one quarter-hour without a price


out_de = zone("DE", one_gap)
blocks = pd.date_range(pd.Timestamp("2025-01-01", tz=TZ), end, freq="4h", inclusive="left")
pd.DataFrame({"RL_CapPrice_FCR_Sym": 15.0, "RL_CapPrice_aFRR_Up": np.where(blocks.year == 2025, 12.0, 9.0)}, index=blocks).to_parquet(os.path.join(out_de, "raw_combined", "RL_FCR.parquet"))


def south(df):
    df["P_DA_IT_SUD"] = df["P_DA"] - 30 * np.exp(-((np.asarray(df.index.hour) - 13) / 3.0) ** 2)
    df.loc[df.index < pd.Timestamp("2025-03-01", tz=TZ), "P_DA_IT_SUD"] = np.nan


out_it = zone("IT", south)
qw.finalize()
t0 = time.time(); yearly, monthly = qw.build_research_panel(); first_run = time.time() - t0
y = yearly.set_index(["zone", "year"])
a = y.loc[("DE", "2025")]
print("R1 zones:", sorted(yearly.zone.unique()), "| price only:", yearly.groupby("zone").price_only.max().to_dict(), "| IT_SICI (no series) skipped:", "IT_SICI" not in set(yearly.zone))
print("R2 DE 2025: days", int(a["days"]), int(a["days_valid"]), "complete", int(a["complete"]), "| p_mean", round(a["p_mean"], 1), "| midday < 1 < evening:", a["ratio_midday"] < 1 < a["ratio_evening"],
      "| pcf single < night:", a["pcf_single_shift"] < a["pcf_night_shift"], "| pcf load", round(a["pcf_load"], 3), "| rank d1, d7 in (0.5, 1):", 0.5 < a["rank_d7"] < 1 and 0.5 < a["rank_d1"] < 1)
print("R3 chain: flex", round(a["flex_value"], 2), ">= d1", a["flex_value"] >= a["flex_value_d1"], ">= d7", a["flex_value"] >= a["flex_value_d7"], "| capture d7 in (0.5, 1):", 0.5 < a["flex_capture_d7"] < 1,
      "| storage", round(a["storage_value"], 1), "> d7:", a["storage_value"] > a["storage_value_d7"] > 0, "| capture in (0.3, 1):", 0.3 < a["storage_capture_d7"] < 1)
m = monthly.set_index(["zone", "month"])
nov = m.loc[("DE", "2025-11")]
print("R4 day with a missing quarter-hour: valid", int(nov["days_valid"]), "| storage days", int(nov["storage_days"]), "| days behind the 15-min gains", int(nov["qh_days"]),
      "| before 10/2025:", int(m.loc[("DE", "2025-06"), "qh_days"]))
print("R4 15-min gains only since 10/2025:", bool(np.isnan(m.loc[("DE", "2025-06"), "storage_qh_gain"])), "|", m.loc[("DE", "2025-11"), "storage_qh_gain"] > 0, m.loc[("DE", "2025-11"), "flex_qh_gain"] > 0,
      "| spread > hourly spread:", m.loc[("DE", "2025-11"), "spread"] > m.loc[("DE", "2025-11"), "spread_h"], "| equal before:", abs(m.loc[("DE", "2025-06"), "spread"] - m.loc[("DE", "2025-06"), "spread_h"]) < 1e-9)
print("R5 reserve prices DE:", a["cap_FCR_Sym"], a["cap_aFRR_Up"], "| merged shares:", round(a["solar_share"], 3), round(a["wind_share"], 3), round(a["VRE_share"], 3),
      "| south cheaper at midday:", y.loc[("IT_SUD", "2025"), "ratio_midday"] < y.loc[("IT", "2025"), "ratio_midday"],
      "| IT_SUD starts 2025-03:", int(y.loc[("IT_SUD", "2025"), "days"]), int(y.loc[("IT_SUD", "2025"), "complete"]), "| no load for a price-only zone:", bool(np.isnan(y.loc[("IT_SUD", "2025"), "pcf_load"])))
pan = qw.panel_dir()


def stamp():
    with open(os.path.join(pan, "RESEARCH_PROVENANCE.json")) as fh:
        return json.load(fh)


prov = stamp()
dd = pd.read_csv(os.path.join(pan, "research_dictionary.csv"))
daily = pd.read_parquet(os.path.join(pan, "research_daily.parquet"))
print("R6 files:", all(os.path.exists(os.path.join(pan, f)) for f in ["research_yearly.csv", "research_monthly.csv", "research_daily.parquet"]),
      "| provenance:", prov["quarterwatt_code"], prov["parameters"]["shift_share"], prov["data_version"] != "", sorted(prov["zones"]),
      "| every column described:", set(dd["column"]) == set(yearly.columns) - {"zone", "year", "price_only"}, "| steps:", sorted(set(dd["step"].dropna())),
      "| daily rows per zone:", daily.groupby("zone").size().nunique() <= 2)
t0 = time.time(); y2, _ = qw.build_research_panel(); second_run = time.time() - t0
same = y2.set_index(["zone", "year"]).drop(columns="price_only")
diff = (same - y.drop(columns="price_only")).abs().max().max()
print("R7 second run reuses the daily table:", second_run < first_run / 2, "| identical:", diff < 1e-9)
import glob
f15 = glob.glob(os.path.join(out_it, "*_15min.parquet"))[0]
tab = pd.read_parquet(f15)
day = tab.index.tz_localize(None).normalize() == pd.Timestamp("2025-03-12")
tab.loc[day, "P_DA"] = tab.loc[day, "P_DA"].to_numpy()[::-1]                            # same prices, other order: sums unchanged
tab.to_parquet(f15)
y4 = qw.build_research_panel(zones=["IT"])[0].set_index(["zone", "year"])
print("R7 changed history is noticed:", abs(y4.loc[("IT", "2025"), "rank_d1"] - y.loc[("IT", "2025"), "rank_d1"]) > 1e-6, abs(y4.loc[("IT", "2025"), "p_mean"] - y.loc[("IT", "2025"), "p_mean"]) < 1e-9,
      "| zones not asked for are kept:", sorted(y4.index.get_level_values(0).unique()), abs(y4.loc[("DE", "2025"), "storage_value"] - a["storage_value"]) < 1e-9)
qw.RESEARCH_PARAMS["shift_share"] = 0.2
y3 = qw.build_research_panel(zones=["DE"])[0].set_index(["zone", "year"])                  # other parameters: every zone, whatever `zones` says
print("R8 parameter change rebuilds every zone:", sorted(y3.index.get_level_values(0).unique()), y3.loc[("DE", "2025"), "flex_value"] > a["flex_value"],
      y3.loc[("IT", "2025"), "flex_value"] > y4.loc[("IT", "2025"), "flex_value"], "| stamped:", stamp()["parameters"]["shift_share"])
qw.RESEARCH_PARAMS["shift_share"] = 0.1

short = monthly[(monthly.zone == "IT_SUD") & (monthly.month == "2025-02")]
print("R9 month before the series starts is absent:", len(short) == 0, "| coverage rule:", bool(monthly.loc[monthly.coverage < 0.9, "p_mean"].isna().all()))
inst = pd.DataFrame(qw.INSTITUTIONS, columns=["scope", "variable", "value", "valid_from", "note", "source", "status"])


def rule(var, day):
    rows = inst[(inst.variable == var) & (inst.valid_from <= day)].sort_values("valid_from")
    return float(rows.value.iloc[-1])


print("R10 market rules:", len(inst), "rows | price limits agree with the code:",
      all(rule("day_ahead_min_price_EUR_MWh", s) == lo and rule("day_ahead_max_price_EUR_MWh", s) == hi for s, lo, hi in qw.SDAC_PRICE_LIMITS),
      "| limits:", qw.SDAC_PRICE_LIMITS[-1], "| status values:", sorted(inst.status.unique()))
print("R11 version:", qw.CODE_VERSION)
