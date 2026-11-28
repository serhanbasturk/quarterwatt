"""verify_storage: a clean project passes; every kind of damage is found; nothing is changed."""
exec(open("harness.py").read())
import glob, json, shutil, hashlib, io, contextlib
now = pd.Timestamp.now()
dw.START_DATE = (now - pd.DateOffset(months=5)).strftime("%Y-%m-01"); dw.START = pd.Timestamp(dw.START_DATE, tz=dw.TZ)
dw.VERBOSE = False; dw.VOLATILE_DAYS = 60; dw.USE_ELIA = False
dw._ALL_ON = {k: v for k, v in dw._ALL_ON.items() if k != "USE_ELIA"}      # Elia is not mocked here
idx_all = pd.period_range("2010-01", "2027-12", freq="M")
for cur, v in {"RON": 4.8, "CZK": 25.0, "PLN": 4.3, "HUF": 380, "HRK": 7.5, "TRY": 30.0}.items():
    dw._ECB_CACHE[cur] = pd.Series(v, index=idx_all)
class Uneven(Mock):                                 # prices that float32 cannot hold exactly (the panel stores float32)
    def query_day_ahead_prices(self, area, start, end):
        i = pd.date_range(start, end, freq="60min", inclusive="left")
        return pd.Series(50.123456789 + 20 * np.sin(np.arange(len(i)) / 3.7), index=i)
UM = Uneven(); dw.get_client = lambda: UM
Z = ["BE", "NL", "PL"]
QW = "Quarterwatt"
def quiet(fn):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        out = fn()
    return out, buf.getvalue()
quiet(lambda: dw.run(Z))
quiet(lambda: dw.finalize(research=True))
os.makedirs(f"{QW}/fx_rates", exist_ok=True); os.makedirs(f"{QW}/code", exist_ok=True)
for cur in ["PLN", "RON", "CZK", "HUF", "HRK", "TRY"]:
    open(f"{QW}/fx_rates/EUR_{cur}_monthly.csv", "w").write("month,rate\n2026-01,4.3\n")
open(f"{QW}/code/quarterwatt.py", "w").write("# code\n")
for parts in ["tariffs/DE_levies.csv", "institutions.csv", "load_profiles/bdew_slp.parquet", "load_profiles/braeuer2020.parquet"]:
    os.makedirs(os.path.dirname(f"{QW}/data/reference/{parts}"), exist_ok=True); open(f"{QW}/data/reference/{parts}", "w").write("x")
os.makedirs(f"{QW}/analysis", exist_ok=True); open(f"{QW}/analysis/mine.txt", "w").write("my notes")
def snapshot():
    return {p: (os.path.getsize(p), hashlib.md5(open(p, "rb").read()).hexdigest())
            for p in glob.glob(f"{QW}/**/*", recursive=True) if os.path.isfile(p) and "/audit/storage_" not in p}
before = snapshot()
res, txt = quiet(lambda: dw.verify_storage(zones=Z, full=True))
bad = res[res.level.isin(["FAIL", "WARN"]) & ~res.detail.str.contains("not PASS at the last audit")]   # constant mock prices -> audit WARN
print("V1 clean project, findings:", len(bad), "| audit result passed on:", bool(res.detail.str.contains("not PASS at the last audit").any()), "| own folder only named:", bool(res.detail.str.contains("analysis").any()),
      "| nothing changed:", snapshot() == before, "| result files:", os.path.exists(f"{QW}/audit/storage_check.csv"), os.path.exists(f"{QW}/audit/storage_manifest.csv"))
if len(bad): print(bad.to_string())
man = pd.read_csv(f"{QW}/audit/storage_manifest.csv")
print("V2 manifest lists every file:", len(man) == len(before), "| bytes agree:", int(man.bytes.sum()) == sum(v[0] for v in before.values()))

def found(check, level, word, **kw):
    r, _ = quiet(lambda: dw.verify_storage(zones=Z, **kw))
    hit = r[(r.check == check) & (r.level == level) & r.detail.str.contains(word, regex=False)]
    others = r[r.level.isin(["FAIL", "WARN"]) & ~r.index.isin(hit.index)]
    return f"{len(hit) > 0} (other findings: {len(others)})"
old = (now - pd.DateOffset(months=4)).strftime("%Y-%m-01")
raw = sorted(glob.glob(f"{QW}/data/zones/BE_Belgium/raw/P_DA/{old}_*.parquet"))[0]
keep = open(raw, "rb").read()
os.remove(raw);                                   print("V3 a month without file or note:", found("raw", "WARN", "without file or note"))
open(raw, "wb").write(keep[:len(keep) // 2]);     print("V4 cut-off file:", found("readable", "FAIL", "damaged raw file", full=True, sample=0))
open(raw, "wb").write(keep)
stale = os.path.join(os.path.dirname(raw), "2014-01-01_2014-02-01__BE.parquet"); open(stale, "wb").write(keep)
print("V5 file of no month:", found("raw", "WARN", "belongs to no month")); os.remove(stale)
twice = raw.replace("__BE", "__BE_OLD"); open(twice, "wb").write(keep)
print("V6 a period saved twice:", found("raw", "WARN", "files for one period")); os.remove(twice)
for stray in [f"{QW}/data/zones/BE_Belgium/output/old_export.csv", f"{QW}/data/panel/panel_v0.csv", f"{QW}/data/zones/XX_Nowhere/a.txt",
              f"{QW}/data/zones/BE_Belgium/raw/P_DA_v1/x.parquet", f"{QW}/code/quarterwatt_old.py"]:
    os.makedirs(os.path.dirname(stray), exist_ok=True); open(stray, "w").write("x")
r, _ = quiet(lambda: dw.verify_storage(zones=Z))
print("V7 leftovers named:", sorted(r[r.level == "WARN"].detail.str.extract(r"(old_export|panel_v0|XX_Nowhere|P_DA_v1|quarterwatt_old)")[0].dropna().unique()))
for stray in [f"{QW}/data/zones/BE_Belgium/output/old_export.csv", f"{QW}/data/panel/panel_v0.csv", f"{QW}/code/quarterwatt_old.py"]: os.remove(stray)
shutil.rmtree(f"{QW}/data/zones/XX_Nowhere"); shutil.rmtree(f"{QW}/data/zones/BE_Belgium/raw/P_DA_v1")
pf = f"{QW}/data/panel/panel_core_1h.parquet"; pk = open(pf, "rb").read()
p = pd.read_parquet(pf); p.loc[p.index[5], "P_DA"] += 0.01; p.to_parquet(pf, index=False)
print("V8 one changed price in the panel:", found("panel", "FAIL", "panel differs from the zone table in: P_DA")); open(pf, "wb").write(pk)
other = [c for c in p.columns if c in dw.PANEL_CORE_COLS and c != "P_DA" and p[c].notna().any()][0]
p = pd.read_parquet(pf); p.loc[p.index[7], other] += 0.01; p.to_parquet(pf, index=False)
r, _ = quiet(lambda: dw.verify_storage(zones=Z)); d = r[(r.check == "panel") & (r.level == "FAIL")].detail
print("V8b one changed value in another column:", len(d) == 1 and other in d.iloc[0] and "P_DA" not in d.iloc[0].replace(other, ""),
      "|", r[r.detail.str.contains("compared with the zone tables")].detail.iloc[0][-64:]); open(pf, "wb").write(pk)
zf = f"{QW}/data/zones/NL_Netherlands/output/Quarterwatt_NL_1h.parquet"; zk = open(zf, "rb").read()
z = pd.read_parquet(zf); z.drop(z.index[100]).to_parquet(zf)
r, _ = quiet(lambda: dw.verify_storage(zones=Z))
print("V9 one hour missing in a zone table:", sorted(r[(r.zone == "NL") & (r.level == "FAIL")].check.unique())); open(zf, "wb").write(zk)
mf = f"{QW}/data/zones/PL_Poland/output/manifest.json"; mk = open(mf).read()
dw.ENTSOE_API_KEY = "abcd1234efgh5678"; open(mf, "w").write(mk.replace("{", '{"note": "abcd1234efgh5678", ', 1))
r, t = quiet(lambda: dw.verify_storage(zones=Z))
print("V10 key in a stored file:", bool(((r.check == "secrets") & (r.level == "FAIL")).any()), "| value not printed:", "abcd1234efgh5678" not in t and "abcd1234efgh5678" not in open(f"{QW}/audit/storage_check.csv").read())
open(mf, "w").write(mk); dw.ENTSOE_API_KEY = None
ry = f"{QW}/data/panel/research_yearly.csv"; rk = open(ry).read()
y = pd.read_csv(ry); y.loc[(y.zone == "BE"), "p_mean"] += 0.5; y.to_csv(ry, index=False)
r, _ = quiet(lambda: dw.verify_storage(zones=Z)); n_cmp = r[r.detail.str.contains("zone-years recomputed")].detail.iloc[0]
print("V11 research mean recomputed:", n_cmp, "| changed value found:", bool(((r.check == "research") & (r.level == "FAIL")).any())); open(ry, "w").write(rk)
vj = f"{QW}/data/panel/VERSION.json"; vk = open(vj).read(); v = json.loads(vk); v["code_version"] = "1.2"; json.dump(v, open(vj, "w"))
print("V12 panel of an older code version:", found("versions", "FAIL", "panel built with code 1.2")); open(vj, "w").write(vk)
res, txt = quiet(lambda: dw.verify_storage(zones=Z, full=True))
print("V13 after restoring everything, findings:", int((res.level.isin(["FAIL", "WARN"]) & ~res.detail.str.contains("not PASS at the last audit")).sum()), "| data as at the start:", snapshot() == before)
quiet(lambda: dw.audit()); v = json.loads(vk); v["zones"] = {z: "PASS" for z in v["zones"]}; json.dump(v, open(vj, "w"))
# V15 what verify_storage names as left over, clean_storage removes, and nothing else
for stray in [f"{QW}/data/zones/BE_Belgium/raw/BalE_Volume_aFRR/2024-01-01_2024-02-01__BE.parquet",
              f"{QW}/data/zones/BE_Belgium/output/raw_combined/Imbalance_Volumes.parquet"]:
    os.makedirs(os.path.dirname(stray), exist_ok=True); open(stray, "wb").write(keep)
r, _ = quiet(lambda: dw.verify_storage(zones=Z)); n_warn = int((r.level == "WARN").sum())
plan, _ = quiet(lambda: dw.clean_storage()); listed = sorted(os.path.basename(p) for p, _ in plan)
mid = snapshot(); quiet(lambda: dw.clean_storage(delete=True)); after = snapshot()
r, _ = quiet(lambda: dw.verify_storage(zones=Z))
gone = sorted(os.path.basename(p) for p in set(mid) - set(after))
print("V15 named:", n_warn, "| listed for removal:", listed, "| removed files:", gone, "| all else untouched:", all(after[p] == mid[p] for p in after) and set(after) <= set(mid),
      "| findings afterwards:", int(r.level.isin(["FAIL", "WARN"]).sum()))
r, _ = quiet(lambda: dw.verify_storage())                      # all 35 zones asked, 3 downloaded
print("V16 zones never downloaded are named, not failed:", bool(r.detail.str.contains("zones not downloaded (not checked): DE FR", regex=False).any()),
      "| findings:", int(r.level.isin(["FAIL", "WARN"]).sum()))
res, txt = quiet(lambda: dw.verify_storage(zones=Z)); print("V14 verdict line:", [l for l in txt.splitlines() if l.startswith(">>> ")][-1])
