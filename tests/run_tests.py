"""Quarterwatt test suite: offline, no API keys needed (all sources are mocked).

    python tests/run_tests.py            # all tests
    python tests/run_tests.py v14 bal    # only tests whose file name contains one of the words

Each test runs in its own empty temporary folder with a fresh copy of quarterwatt.py
and checks the printed results against the expected lines below."""
import subprocess, shutil, os, sys, tempfile, time
HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.join(os.path.dirname(HERE), "quarterwatt.py")
TESTS = [
 ("download pipeline + offline rebuild", "test_pipeline.py", "", [
   "TR P_SMF (3300*90/3000=99): [99.]", "DE P_ID_AEP: [1234.56] NaN 0", "(10/1.1*3.412=31.02): 31.02",
   "TR LCA CO2: 441.3 | direct: 469.1", "calls unchanged: True | rows equal: True"]),
 ("Poland end-to-end (PLN, A03 gaps, imbalance)", "test_poland.py", "", [
   "PL P_DA monthly median : [44.0, 44.0, 44.0, 44.0, 44.0, 44.0, 44.0]",
   "PL imbalance (Long)     : [45.0, 45.0, 45.0, 45.0, 45.0, 45.0, 45.0]",
   "DE P_DA_PL monthly      : [44.0, 44.0, 44.0, 44.0, 44.0, 44.0, 44.0]",
   "unconverted             : None", "rebuild identical       : True True"]),
 ("currency rules BG/NO/HU/HR + NTP parser", "test_cur2.py", "", [
   "BG yearly median: [33.7", "NO_1: {}", "HU imb max ratio month: 1.12",
   "HR imb/DA by year: [1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0]", "45.67", "1234.56"]),
 ("Bulgaria single switch, realistic level gap", "test_bg.py", "", [
   "BG months still ~1.96x too high: 0", "2016-10-31 2022-01-20 1908"]),
 ("A03 gap fill", "test_a03.py", "", [
   "Jan 2 00-05 (CET day starts 00:00, previous = none) : [23.0, 23.0, 23.0, 23.0, 23.0, 29.0]",
   "Jan 3 full NaN stays: True | end stays NaN: True"]),
 ("FX fallback frankfurter / saved copy / none", "test_fx.py", "", [
   "frankfurter: 4.4 True True", "saved copy: 4.4", "none: None", "values kept: 200.0"]),
 ("FX fallback FRED", "test_fred.py", "", ["4.28 4.29", "RON: None"]),
 ("CZ rule, price bounds, generation columns, IT CO2, NTP 400", "test_fix2.py", "", [
   "CZ imb/DA level: 1.0", "3900 in 2023 kept: 1", "'Gen_Fossil_Gas': [1.0, 2.0]",
   "['Gen_Biomass', 'Gen_Hydro_Pumped_Storage_Consumption', 'Gen_Solar']", "= 269.0", "DE unchanged: 24.0", "ntp: 200"]),
 ("audit detects wrong currency / missing zone", "test_panel.py", "", [
   "P_DA >1.7x continental median in 3 months", "no hourly table found (not downloaded yet?) -> not in the panel"]),
 ("35-zone stress: audit + panel + finalize", "test_stress.py", "", [
   "| rows per zone as expected: True", "load_panel: ['DE', 'TR'] | DE one hour more than TR (time zones): 1",
   "   none", "zones: {'PASS': 35}"]),
 ("edge cases: BG switch, FX gaps, yearly aggregation, state", "test_review.py", "", [
   "R4 hours still in BGN: 0 | hours wrongly divided: 0", "R5 skipped logged: ['P_DA (reference SK missing)']",
   "R6 imb 2017 NaN: True | 2019 value: 50.0 | logged: [36]", "R7 yearly max: 999.0 | loadweighted: 31.489 expected 31.489 | col: True",
   "R9 zone after status: BE Europe/Berlin", "R9 offline undownloaded: (None, None) | folder created: False",
   "R10 wrong hours with spike: 0 | to: 2021-05-10", "R11 BGN check: True", "R12 months without rate: [36]", "R13 failures kept: 1"]),
 ("clean_storage: only unused items, switches off, .bak restore", "test_clean.py", "", [
   "kept (your own entries in Quarterwatt/, never deleted): analysis, archive",
   "PLAN: ['data/zones/DE_Germany/diagnose_output.txt', 'data/zones/DE_Germany/raw/Net_Position_old', 'data/zones/DE_Germany/raw/P_DA/2016-01.parquet.bak', 'data/zones/XX_Nowhere']",
   "UNCHANGED BEFORE DELETE: True", "AFTER: weather kept True | P_DA kept True | restored True | own folders kept True | audit kept True | bak removed True",
   "SWITCH RESTORED: False"]),
 ("secrets, balancing energy, IDA2/3, generation-forecast fallback, licences, reference data", "test_sources.py", "", [
   "S1 key from env: True | no credentials in code: True", "S1 ntp error: True", "S1 NTP datasets still registered: True",
   "S1 EPIAS datasets registered: True", "S2 cols: ['P_BalE_aFRR_Down', 'P_BalE_aFRR_Up'] | rows: 8 | first up: 110.0 | 4th up: 110.0",
   "S2 IDA areas before/after start: [] ['DE_LU']",
   "S3 fallback hours: 96", "S4 licences: False False True True False False unknown",
   "S5 levies: 87 | EEG 2022: 3.723 | Offshore 2026: 0.941", "S5 SLP: 11 profiles | 2024 kWh per MWh/a: 1000.0 | tz: Europe/Berlin | quarters 2024: 35136 | NaN: 0",
   "S5 braeuer: ['2016_IP1', '2016_IP2', '2017_P1', '2017_P2']", "first time: 2016-01-01 00:00:00",
   "F1 IDA June 2024: ['DE_LU'] | BalE 2018/2019: [] ['DE_LU']",
   "F8 EEG 2022 periods: [('2022-01-01', '2022-06-30', 3.723), ('2022-07-01', '2022-12-31', 0.0)]",
   "F7 licences: False ENTSO-E True", "F2 BalE currency WARNs: []", "F2 BalE in CZK detected: True"]),
 ("balancing energy end-to-end incl. HUF detection", "test_balancing.py", "", [
   "E DE cols: ['P_BalE_aFRR_Down', 'P_BalE_aFRR_Up', 'P_BalE_mFRR_Down', 'P_BalE_mFRR_Up'] | up price: 80.0",
   "E HU cols: ['P_BalE_aFRR_Down', 'P_BalE_aFRR_Up', 'P_BalE_mFRR_Down', 'P_BalE_mFRR_Up'] | up price: 80.0",
   "E HU conversions: ['P_BalE_aFRR_*', 'P_BalE_mFRR_*']"]),
 ("Germany without netztransparenz secrets keeps stored data", "test_ntp_missing.py", "", [
   "netztransparenz credentials missing", "N kept: True True | failures: 0"]),
 ("secrets clean-up, no volume dataset, Braeuer time axis, stale reference rebuild", "test_reference.py", "", [
   "K1 secrets: 'abc-123' 'xyz' ''", "K2 volume registered: False | price registered: True",
   "K3 2016 first: 2016-01-01 00:00:00+01:00 | last: 2016-12-31 23:45:00+01:00 | n per plant: [35136, 35136]",
   "K3 utc steps: [Timedelta('0 days 00:15:00')] | midnight value: 0.0 | IP2: 3.5", "summer 00:00 local = row of 23:00 UTC+1: 92.0",
   "K4 2017 n: {'P1': 35039, 'P2': 35040} | unique: True | tz: Europe/Berlin | utc steps: [Timedelta('0 days 00:15:00')]",
   "K5 rebuilt: True 4",
   "K7 version: 1.3 | no credentials: True"]),
 ("v1.1: regelleistung harmonisation, quarter-hour panel indicators, dictionary units and licences", "test_v11.py", "", [
   "H1 old per hour: [10.0] | new: [12.0] | raw kept: True",
   "H2b DST 00-04 (5 h): 4.0 | per-hour column wins: [7.0] | FCR local price: [20.0, 20.0, 10.0, 20.0] | twice: True | only MIN: []",
   "H4 hourly era, qh = hourly: True 0.0",
   "H2 before: 15.0 | DST 00-04 (3 h): 20.0 | after German end: 20.0",
   "'Elia_netregulationvolume': 'MW', 'Elia_systemimbalance': 'MW', 'Elia_ace': 'MW', 'Elia_imbalanceprice': 'EUR/MWh'",
   "'P_SMF_TRY': 'TRY/MWh', 'P_SMF': 'EUR/MWh', 'P_DA_TRY': 'TRY/MWh', 'P_DA_USD': 'USD/MWh', 'P_DA_FR': 'EUR/MWh'",
   "H3 unknown licences: [] | empty units: []",
   "H4 Oct neg hours hourly / qh: 0 7.75 | spread hourly / qh: 55.0 220.0", "H4 without p15 no qh cols: True",
   "H5 raw tables: [['DE', 'raw_combined/RL_aFRR.parquet', 'regelleistung.net - derived only, TSO consent required']]",
   "H5 timestamp listed: False | qh cols: True | DE Oct qh neg: 7.75", "H6 version: 1.3"]),
 ("v1.3: research methods (profile cost, price shape, load shifting, storage, information), research panel, price limits, renewables sum", "test_research.py", "", [
   "M1 identity pcf-1 = corr*cv*cv: True | flat profile: 1.0 | coverage: 0.9984 | empty load: True",
   "M2 shift = linear program: True | day lengths: [92, 96, 100] | day with gaps left out: True | saving > 0: True | more share, more saving: True | share 0: True",
   "M3 lag keeps the clock time across the clock change: True | first week empty: True | naive <= informed: True | capture in (0,1): True",
   "M4 storage, two-price day: 185.0582 = analytic 185.0582 | cycles: 1.0 | flat price: True",
   "M5 dispatch feasible: True | ends empty: True | converter: True | cycle limit: True",
   "M6 more cycles: True | lossless: True | week-old plan: True | hourly prices on a 15-min grid: True | 15-min worth more than hourly blocks: True",
   "M7 profile hours: {'baseload': 8760, 'single_shift': 2349, 'two_shift': 4176, 'night_shift': 2088} | holiday off: 0.0 | no night shift into the day after a holiday: 0.0 | Fri night runs into Sat: 6.0",
   "M8 shape of price = hour + 10: {'p_night': 12.5, 'p_morning': 17.5, 'p_midday': 22.5, 'p_evening': 29.0, 'spread': 23.0, 'spread_h': 23.0, 'rank_d1': 1.0, 'rank_d7': 1.0} | pcf single shift: 1.0233 = 22/21.5",
   "M9 equal plan prices: order of the intervals does not matter: True | energy kept: True | cap < 1 refused: True | storage schedule unique: True",
   "M10 a real gap is not filled by the lag: 3 | skipped hour is: True | hour with a missing quarter has no block price: 4 | 25-hour day: 70.0 70.0 | hourly load on 15-min prices, coverage: 0.25 | night shift, first morning (a Monday / a Tuesday): 0.0 6.0",
   "M11 second algorithm: ['highs', 'highs-ds'] | same schedule: True | unsolved days left out: 3",
   "note: storage dispatch not solved on 3 day(s) (2025-03-01, 2025-03-02, 2025-03-03) -> left out",
   "P1 kept after the limits of the delivery day: [0, 0, 1, 0, 0, 1, 0] [1, 1, 1, 1, 1, 1, 1] | removed: 5", "P1 TR untouched: 7",
   "P2 VRE by year: [nan, 300.0, 308.8, 315.0] | gap stays empty: 0 | residual 2023-01: 700.0 | types: [1, 2, 3]",
   "'VRE_share': [nan, 0.3, 0.309, 0.315], 'solar_share': [nan, 0.1, 0.1, 0.1], 'wind_share': [0.2, 0.2, 0.209, 0.215], 'VRE_share_lb': [0.2, 0.3, 0.309, 0.314], 'VRE_types_min': [1, 2, 2, 2], 'VRE_types_zone': [3, 3, 3, 3]} | hours 2021: 0 8760",
   "P2 empty column ignored: 300.0 | no VRE columns: True | large late series is not assumed zero: True 450.0",
   "R1 zones: ['DE', 'IT', 'IT_SUD'] | price only: {'DE': 0, 'IT': 0, 'IT_SUD': 1} | IT_SICI (no series) skipped: True",
   "R2 DE 2025: days 365 365 complete 1 | p_mean 61.8 | midday < 1 < evening: True | pcf single < night: True | pcf load 1.001 | rank d1, d7 in (0.5, 1): True",
   "R3 chain: flex 3.95 >= d1 True >= d7 True | capture d7 in (0.5, 1): True | storage 62.7 > d7: True | capture in (0.3, 1): True",
   "R4 day with a missing quarter-hour: valid 30 | storage days 29 | days behind the 15-min gains 29 | before 10/2025: 0",
   "R4 15-min gains only since 10/2025: True | True True | spread > hourly spread: True | equal before: True",
   "R5 reserve prices DE: 15.0 12.0 | merged shares: 0.127 0.18 0.307 | south cheaper at midday: True | IT_SUD starts 2025-03: 306 0 | no load for a price-only zone: True",
   "R6 files: True | provenance: 1.3 0.1 True ['DE', 'IT', 'IT_SUD'] | every column described: True | steps: ['0 signal', '1 constraint', '2 information', 'explanatory'] | daily rows per zone: True",
   "R7 second run reuses the daily table: True | identical: True", "IT: stored days differ from the data -> recomputed completely",
   "R7 changed history is noticed: True True | zones not asked for are kept: ['DE', 'IT', 'IT_SUD'] True",
   "method parameters changed -> the daily table is rebuilt for every zone", "R8 parameter change rebuilds every zone: ['DE', 'IT', 'IT_SUD'] True True | stamped: 0.2",
   "R9 month before the series starts is absent: True | coverage rule: True",
   "R10 market rules: 16 rows | price limits agree with the code: True | limits: ('2026-05-29', -600.0, 4000.0) | status values: ['reported', 'verified']",
   "R11 version: 1.3"]),
 ("verify_storage: a clean project passes, every kind of damage is found, nothing is changed", "test_verify.py", "", [
   "V1 clean project, findings: 0 | audit result passed on: True | own folder only named: True | nothing changed: True | result files: True True",
   "V2 manifest lists every file: True | bytes agree: True",
   "V3 a month without file or note: True (other findings: 1)", "V4 cut-off file: True (other findings: 1)",
   "V5 file of no month: True (other findings: 1)", "V6 a period saved twice: True (other findings: 1)",
   "V7 leftovers named: ['P_DA_v1', 'XX_Nowhere', 'old_export', 'panel_v0', 'quarterwatt_old']",
   "V8 one changed price in the panel: True (other findings: 1)",
   "V8b one changed value in another column: True | s compared with the zone tables (number of values and their sum)",
   "V16 zones never downloaded are named, not failed: True | findings: 0", "V9 one hour missing in a zone table: ['panel', 'tables']",
   "V10 key in a stored file: True | value not printed: True",
   "V11 research mean recomputed: 3 zone-years recomputed from the 15-min tables | changed value found: True",
   "V12 panel of an older code version: True (other findings: 1)",
   "V13 after restoring everything, findings: 0 | data as at the start: True",
   "V15 named: 2 | listed for removal: ['BalE_Volume_aFRR', 'Imbalance_Volumes.parquet'] | removed files: ['2024-01-01_2024-02-01__BE.parquet', 'Imbalance_Volumes.parquet'] | all else untouched: True | findings afterwards: 0",
   "V14 verdict line: >>> STORAGE OK: nothing missing, nothing left over, nothing damaged (raw files read: the last three months and 1,500 at random of"]),
 ("monthly_update: one call without a person, data folder from QUARTERWATT_DIR, report and exit code", "test_monthly.py", "", [
   "U1 no key: FAIL | said so: True | no zone folder: True | report written: FAIL",
   "U1 without a keyboard the key is not asked for: error: ENTSOE_API_KEY is not set",
   "U2 no exchange rates: FAIL | nothing downloaded: True",
   "U3 run: WARN | zones updated: 2 | panel: True True | research: True | storage FAIL: 0 | nothing outside the folder: True | verbose table left out: True",
   "U3 history lines: 3 | last: WARN | key in no report: True",
   "U4 one zone with failed months: WARN | incomplete: ['NL'] | updated: 1 | asked twice: True | panel still built: True",
   "U5 error: FAIL | stopped by an error: ValueError: boom securi | token masked: True",
   "U6 script without key: exit 1 | report: FAIL",
   "U7 empty data disk: exit 1 | refused before any download: True | no data folder: True"]),
 ("resume after a disconnect (zones and recent months)", "test_resume.py", "", [
   "T1 first run calls > 50: True | state: ['BE', 'NL'] True", "T2 second run calls: 0",
   "T3 resume NL calls (smoke test only): 1 | NL back in state: True", "T4 .empty for recent months: 0 | .checked: True",
   "T5 force refetches (smoke only, files fresh): 1", "T6 stale -> full refetch: True", "T7 data kept: True",
   "T8 rebuild ignores state, no calls: 0",
   "T9 resume skips rebuilt zones: True True | second time both: True | without resume none: True | download state kept: True",
   "T10 other code version rebuilds again: True"]),
 ("balancing price currency from the XML, refetch of files without currency, HTTP 400 kept, single-price systems, CH excluded", "test_balancing_currency.py", "", [
   "X1 cols: ['P_BalE_aFRR_Down', 'P_BalE_aFRR_Up', 'Cur_BalE_aFRR'] | up: 700.0 | cur: 946.0 | rows: 8",
   "X2 CZ up: 80.0 | down: 20.0 | Cur cols: [] | how: ['XML currency_Unit']",
   "X3 rejected files: 2 | reason kept: True", "| manifest: 2", "X3 second run Net_Position calls: 0",
   "X4 legacy refetched: True | has Cur now: True", "X4 third run calls: 0",
   "X4b offline: empty: True | manifest: ['P_BalE_aFRR_Down'] | audit: ['WARN'] | mFRR kept: True",
   "X4b next run fetches the fresh files again: True | values back: 80.0 | all with Cur: True",
   "X5 RO legacy up (400 RON/5): 80.0",
   "X6 empty months: ['2024-01', '2024-02'] | March kept: 120.0",
   "X7 CH BalE: False | DE BalE: ['BalE_Price_aFRR', 'BalE_Price_mFRR'] | probe: False | volume fn: False"]),
]
TESTS.append(("robustness: open month rebuild, key masking, resume with failures, zone order, API ban, unknown currency, parser, weather", "test_robustness.py", "", [
    "R1 Nov hours after download / next day / next month: 144 144 144", "R10 newest file used: 77.0",
    "R2 key in error: False | masked: True", "R2 files fixed: 1 | key left: False | second pass: 0",
    "R3 NL marked done despite failure: False", "R7 order: ['SK', 'GR', 'BG', 'CZ']",
    "R9 stopped early: True | AT marked done: False", "R4 PL legacy up: True | logged: True",
    "R5 down points: 3 | sym (A03 curve, 1 point -> 4): 4 | up over two periods: 8 | cur: 985.0",
    "R6 missing weather hours: {'TR': 0, 'FR': 0}", "R11 Jan emptied: True | Feb kept: True"]))
TESTS.append(("handbook recipes run on synthetic data", "test_handbook.py", "",
              ["handbook recipes run: 11/11", "methods in the handbook: True | shift window: True | naive <= informed: True | battery > 0: True", "lwaec plausible: True | profile factor: True | capture years: [2023, 2024, 2025] | joined rows: 200 | wide cols: ['DE', 'FR', 'PL']"]))
TESTS.append(("API contract: every ENTSO-E call matches the installed entsoe-py", "test_contract.py", "",
              ["signature errors: [] 0", "other errors: 0"]))

only = sys.argv[1:]
res = []
for name, script, _mod, expect in TESTS:
    if only and not any(o in script for o in only):
        continue
    d = tempfile.mkdtemp(prefix="qw_")
    for f in os.listdir(HERE):
        if f.endswith(".py") and f != "run_tests.py":
            shutil.copy(os.path.join(HERE, f), d)
    shutil.copy(os.path.join(os.path.dirname(HERE), "docs", "HANDBOOK.md"), d)
    shutil.copy(CODE, os.path.join(d, "quarterwatt.py"))
    t0 = time.time()
    p = subprocess.run([sys.executable, "-W", "ignore::ResourceWarning", script], cwd=d,
                       capture_output=True, text=True, timeout=2400,
                       env=dict(os.environ, QW_REPO=os.path.dirname(HERE)))
    out = p.stdout + p.stderr
    missing = [e for e in expect if e not in out]
    ok = not missing and p.returncode == 0
    res.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}  ({time.time() - t0:.0f}s)", flush=True)
    if not ok:
        print("   missing:", missing, "| returncode", p.returncode)
        print("   " + "\n   ".join(out.splitlines()[-15:]))
    shutil.rmtree(d, ignore_errors=True)
print(f"\n{sum(res)}/{len(res)} tests passed")
sys.exit(0 if all(res) else 1)
