"""Regular update without a person (server, scheduler):

    QUARTERWATT_DIR=/data/Quarterwatt ENTSOE_API_KEY=... python scripts/monthly_update.py

Credentials are read from environment variables only (ENTSOE_API_KEY, NTP_CLIENT_ID,
NTP_CLIENT_SECRET, EPIAS_USERNAME, EPIAS_PASSWORD). The report is written to
<QUARTERWATT_DIR>/audit/last_run.json. Exit code 0 = finished (status OK or WARN),
1 = FAIL.

Optional settings:
    QW_ZONES="BE NL"       download only these zones (a test)
    QW_EXPECT_ZONES=35     refuse to start unless at least this many zones are already in
                           the data folder: protects a server whose disk is empty or not
                           attached from downloading twelve years again"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import quarterwatt as qw                                                    # noqa: E402

expect = int(os.environ.get("QW_EXPECT_ZONES", "0") or 0)
if expect:
    qw.USE_GOOGLE_DRIVE = False
    have = [z for z in qw.ALL_ZONES
            if os.path.exists(os.path.join(qw.zone_location(z)[0], "output", f"{qw.zone_location(z)[1]}_1h.parquet"))]
    if len(have) < expect:
        print(f"!! {len(have)} of {expect} expected zones found in {qw.root_dir()} -> not started "
              "(is the data disk attached and filled?). Nothing was downloaded or changed.")
        sys.exit(1)
zones = os.environ.get("QW_ZONES", "").split() or None
report = qw.monthly_update(zones)
sys.exit(0 if report["status"] != "FAIL" else 1)
