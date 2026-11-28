"""monthly_update: the whole update in one call, without a person; data folder from QUARTERWATT_DIR."""
exec(open("harness.py").read())
import json, io, contextlib, glob, subprocess
now = pd.Timestamp.now()
dw.START_DATE = (now - pd.DateOffset(months=4)).strftime("%Y-%m-01"); dw.START = pd.Timestamp(dw.START_DATE, tz=dw.TZ)
dw.VOLATILE_DAYS = 60; dw.USE_ELIA = False
dw._ALL_ON = {k: v for k, v in dw._ALL_ON.items() if k != "USE_ELIA"}
os.environ["QUARTERWATT_DIR"] = os.path.abspath("lake/QW")
dw.ENTSOE_API_KEY = "k" * 12
real_fx, FX = dw.fx_check, {"ok": True}
dw.fx_check = lambda *a, **k: FX["ok"]
idx_all = pd.period_range("2010-01", "2027-12", freq="M")
for cur in ["RON", "CZK", "PLN", "HUF", "HRK", "TRY"]: dw._ECB_CACHE[cur] = pd.Series(4.0, index=idx_all)
def quiet(fn):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        out = fn()
    return out, buf.getvalue()
Z = ["BE", "NL"]
# U1 no key: stops at once, asks nobody, changes nothing
dw.ENTSOE_API_KEY = ""; os.environ.pop("ENTSOE_API_KEY", None)
r, t = quiet(lambda: dw.monthly_update(Z))
print("U1 no key:", r["status"], "| said so:", "ENTSOE_API_KEY is not set" in r["messages"][0], "| no zone folder:", not os.path.exists("lake/QW/data"),
      "| report written:", json.load(open("lake/QW/audit/last_run.json"))["status"])
import importlib.util
spec = importlib.util.spec_from_file_location("qw_fresh", "quarterwatt.py"); fresh = importlib.util.module_from_spec(spec); spec.loader.exec_module(fresh)
fresh.ENTSOE_API_KEY = ""; keep_in, sys.stdin = sys.stdin, io.StringIO("")     # no terminal, as on a server
try:
    fresh.get_api_key(); asked = "returned"
except RuntimeError as ex:
    asked = "error: " + str(ex)[:29]
sys.stdin = keep_in
print("U1 without a keyboard the key is not asked for:", asked)
dw.get_api_key = lambda: "x"; dw.ENTSOE_API_KEY = "k" * 12
# U2 no exchange rates: stops before any download
FX["ok"] = False
r, t = quiet(lambda: dw.monthly_update(Z))
print("U2 no exchange rates:", r["status"], "| nothing downloaded:", not os.path.exists("lake/QW/data")); FX["ok"] = True
# U3 the normal run
os.makedirs("lake/QW/fx_rates", exist_ok=True)
for cur in ["PLN", "RON", "CZK", "HUF", "HRK", "TRY"]: open(f"lake/QW/fx_rates/EUR_{cur}_monthly.csv", "w").write("month,rate\n2026-01,4.0\n")
r, t = quiet(lambda: dw.monthly_update(Z))
st = json.load(open("lake/QW/audit/run_state.json"))
print("U3 run:", r["status"], "| zones updated:", r["zones_updated"], "| panel:", r["panel_built"], os.path.exists("lake/QW/data/panel/panel_core_1h.parquet"),
      "| research:", os.path.exists("lake/QW/data/panel/research_yearly.csv"), "| storage FAIL:", r["storage_fail"],
      "| nothing outside the folder:", not os.path.exists("Quarterwatt"), "| verbose table left out:", "QUALITY REPORT" not in t)
h = pd.read_csv("lake/QW/audit/run_history.csv")
c = pd.read_csv("lake/QW/audit/storage_check.csv"); print("U3 storage findings:", c[c.level.isin(["FAIL", "WARN"])].detail.str[:60].tolist())
print("U3 history lines:", len(h), "| last:", h.status.iloc[-1], "| key in no report:", "kkkkkkkk" not in open("lake/QW/audit/last_run.json").read() + open("lake/QW/audit/run_history.csv").read() + t)
# U4 a source fails for one zone: second attempt is made, zone reported, the rest finished
class Flaky(Mock):
    def __init__(self): self.n = 0
    def query_load(self, area, start, end):
        if "NL" in str(area):
            self.n += 1
            raise ConnectionError("server down")
        raise NoMatchingDataError
FL = Flaky(); dw.get_client = lambda: FL; dw.RESUME_HOURS = 0; dw.MAX_TRIES = 1
r, t = quiet(lambda: dw.monthly_update(Z))
print("U4 one zone with failed months:", r["status"], "| incomplete:", sorted(r["zones_incomplete"]), "| updated:", r["zones_updated"],
      "| asked twice:", t.count("#  Netherlands (NL)") == 2, "| panel still built:", r["panel_built"])
# U5 an error inside: the report is written all the same
dw.finalize = lambda **k: (_ for _ in ()).throw(ValueError("boom securityToken=abc123"))
r, t = quiet(lambda: dw.monthly_update(Z))
print("U5 error:", r["status"], "|", r["messages"][-1][:44], "| token masked:", "abc123" not in json.dumps(r))
# U6 the script: exit code and the folder from the environment
env = dict(os.environ, QUARTERWATT_DIR=os.path.abspath("lake2/QW")); env.pop("ENTSOE_API_KEY", None)
os.makedirs("scripts", exist_ok=True); open("scripts/monthly_update.py", "w").write(open(os.path.join(os.environ["QW_REPO"], "scripts", "monthly_update.py")).read())
p = subprocess.run([sys.executable, "scripts/monthly_update.py"], env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL)
print("U6 script without key: exit", p.returncode, "| report:", json.load(open("lake2/QW/audit/last_run.json"))["status"])
env["QW_EXPECT_ZONES"] = "35"; env["ENTSOE_API_KEY"] = "k" * 12
p = subprocess.run([sys.executable, "scripts/monthly_update.py"], env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL)
print("U7 empty data disk: exit", p.returncode, "| refused before any download:", "0 of 35 expected zones found" in p.stdout, "| no data folder:", not os.path.exists("lake2/QW/data"))
